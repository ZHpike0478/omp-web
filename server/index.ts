/**
 * omp-web server: bridges `omp --mode rpc` subprocesses to browser WebSockets.
 *
 * REST:
 * - POST   /api/session            { cwd, resume?, continue?, model?, thinking? } → { sessionId }
 * - GET    /api/sessions           → running web-managed sessions
 * - GET    /api/session/:id/state  → omp get_state passthrough
 * - POST   /api/session/:id/abort
 * - DELETE /api/session/:id        → dispose subprocess
 * - GET    /api/recent?cwd=...     → recent saved omp sessions (SessionManager listing via CLI is not exposed; we scan the session dir)
 *
 * WS /ws/:id:
 * - client → server JSON commands: { action: "prompt" | "steer" | "follow_up" | "abort" | "extension_ui_response" | "host_tool_result", ... }
 * - server → client: every RPC event frame (agent events, extension_ui_request, host_tool_call, ...) plus { type: "attached", sessionId } on connect.
 */
import { Hono } from "hono";
import { createNodeWebSocket } from "@hono/node-ws";
import { createServer } from "node:http";
import { randomUUID } from "node:crypto";
import { OmpRpcClient, type AnyJson } from "./rpc-client.ts";
import { readRecentSessions } from "./recent.ts";

interface WsLike {
  send: (data: string) => void;
  close: (code?: number, reason?: string) => void;
}

interface ManagedSession {
  id: string;
  cwd: string;
  client: OmpRpcClient;
  createdAt: number;
  /** Event fan-out targets (browser sockets). */
  sockets: Set<any>;
  unsub: () => void;
  onExit: (code: number | null, signal: string | null) => void;
  exitInfo: { code: number | null; signal: string | null; at: number } | null;
}

/** Map: dynamic membership with iteration/clear — string-keyed but long-lived. */
const sessions = new Map<string, ManagedSession>();

function broadcast(session: ManagedSession, frame: AnyJson): void {
  const data = JSON.stringify(frame);
  for (const ws of session.sockets) {
    try {
      ws.send(data);
    } catch {
      session.sockets.delete(ws);
    }
  }
}

function attachClient(session: ManagedSession, ws: WsLike): void {
  session.sockets.add(ws);
  ws.send(
    JSON.stringify({
      type: "attached",
      sessionId: session.id,
      cwd: session.cwd,
      exitInfo: session.exitInfo,
    }),
  );
}

function detachClient(session: ManagedSession, ws: WsLike): void {
  session.sockets.delete(ws);
}

const app = new Hono();

app.post("/api/session", async (c) => {
  type CreateBody = {
    cwd?: string;
    resume?: string;
    continue?: boolean;
    model?: string;
    thinking?: string;
  };
  const body = (await c.req.json<CreateBody>().catch(() => ({}))) as CreateBody;
  const cwd = body.cwd && body.cwd.trim() ? body.cwd.trim() : process.cwd();
  const id = randomUUID().slice(0, 8);

  const client = new OmpRpcClient({
    cwd,
    resume: body.resume,
    continue: body.continue,
    model: body.model,
    thinking: body.thinking,
    onExit: (code, signal) => {
      const session = sessions.get(id);
      if (session) {
        session.exitInfo = { code, signal, at: Date.now() };
        broadcast(session, { type: "omp_exit", code, signal });
      }
    },
  });

  try {
    await client.ready;
  } catch (e) {
    sessions.delete(id);
    return c.json(
      { error: `failed to start omp rpc: ${e instanceof Error ? e.message : String(e)}` },
      500,
    );
  }

  const unsub = client.onEvent((event) => {
    const session = sessions.get(id);
    if (session) broadcast(session, event);
  });

  const session: ManagedSession = {
    id,
    cwd,
    client,
    createdAt: Date.now(),
    sockets: new Set(),
    unsub,
    onExit: () => {},
    exitInfo: null,
  };
  sessions.set(id, session);
  return c.json({ sessionId: id, cwd });
});

app.get("/api/sessions", (c) => {
  const list = [...sessions.values()].map((s) => ({
    id: s.id,
    cwd: s.cwd,
    createdAt: s.createdAt,
    clients: s.sockets.size,
    exited: s.client.isExited,
    exitInfo: s.exitInfo,
  }));
  return c.json({ sessions: list });
});

app.get("/api/session/:id/state", async (c) => {
  const session = sessions.get(c.req.param("id"));
  if (!session) return c.json({ error: "unknown session" }, 404);
  try {
    const resp = await session.client.request("get_state");
    return c.json(resp.data ?? {});
  } catch (e) {
    return c.json(
      { error: e instanceof Error ? e.message : String(e) },
      502,
    );
  }
});

app.post("/api/session/:id/abort", async (c) => {
  const session = sessions.get(c.req.param("id"));
  if (!session) return c.json({ error: "unknown session" }, 404);
  try {
    const resp = await session.client.request("abort");
    return c.json({ ok: resp.success });
  } catch (e) {
    return c.json({ error: e instanceof Error ? e.message : String(e) }, 502);
  }
});

app.delete("/api/session/:id", async (c) => {
  const id = c.req.param("id");
  const session = sessions.get(id);
  if (!session) return c.json({ error: "unknown session" }, 404);
  session.unsub();
  await session.client.dispose();
  sessions.delete(id);
  return c.json({ ok: true });
});

app.get("/api/recent", async (c) => {
  const cwd = c.req.query("cwd") || process.cwd();
  try {
    const recent = await readRecentSessions(cwd);
    return c.json({ sessions: recent.slice(0, 20) });
  } catch (e) {
    return c.json(
      { error: e instanceof Error ? e.message : String(e) },
      500,
    );
  }
});

// --- WebSocket ---------------------------------------------------------------

const { injectWebSocket, upgradeWebSocket } = createNodeWebSocket({ app });

app.get(
  "/ws/:id",
  upgradeWebSocket((c) => {
    const id: string = c.req.param("id") ?? "";
    return {
      onOpen(_event, ws) {
        const session = sessions.get(id);
        if (!session) {
          ws.close(4004, "unknown session");
          return;
        }
        attachClient(session, ws as unknown as WsLike);
        // Keep the raw ws handle for detach; hono-node-ws ws has send/close.
        (ws as any).__ompSession = session;
      },
      async onMessage(event, ws) {
        const session = (ws as any).__ompSession as ManagedSession | undefined;
        if (!session) return;
        let msg: AnyJson;
        try {
          msg = JSON.parse(String(event.data));
        } catch {
          ws.send(JSON.stringify({ type: "error", error: "bad JSON" }));
          return;
        }
        const action = msg.action as string;
        try {
          switch (action) {
            case "prompt": {
              const streaming = await isStreaming(session);
              const resp = await session.client.request("prompt", {
                message: String(msg.message ?? ""),
                ...(streaming ? { streamingBehavior: msg.streamingBehavior ?? "followUp" } : {}),
              });
              ws.send(JSON.stringify({ type: "prompt_ack", data: resp.data }));
              break;
            }
            case "steer":
              await session.client.request("steer", { message: String(msg.message ?? "") });
              break;
            case "follow_up":
              await session.client.request("follow_up", { message: String(msg.message ?? "") });
              break;
            case "abort":
              await session.client.request("abort");
              break;
            case "extension_ui_response": {
              // passthrough, no correlated response
              session.client.sendRaw({
                type: "extension_ui_response",
                ...(msg as AnyJson),
              });
              break;
            }
            case "host_tool_result":
            case "host_tool_update":
            case "host_uri_result":
              session.client.sendRaw({ ...(msg as AnyJson) });
              break;
            case "get_state": {
              const resp = await session.client.request("get_state");
              ws.send(JSON.stringify({ type: "state", data: resp.data }));
              break;
            }
            case "set_model":
              await session.client.request("set_model", {
                provider: String(msg.provider ?? ""),
                modelId: String(msg.modelId ?? ""),
              });
              break;
            case "set_thinking_level":
              await session.client.request("set_thinking_level", {
                level: String(msg.level ?? "medium"),
              });
              break;
            case "compact": {
              const extra: AnyJson = {};
              if (msg.customInstructions) extra.customInstructions = String(msg.customInstructions);
              await session.client.request("compact", extra);
              break;
            }
            default:
              ws.send(JSON.stringify({ type: "error", error: `unknown action: ${action}` }));
          }
        } catch (e) {
          ws.send(
            JSON.stringify({
              type: "error",
              action,
              error: e instanceof Error ? e.message : String(e),
            }),
          );
        }
      },
      onClose(_event, ws) {
        const session = (ws as any).__ompSession as ManagedSession | undefined;
        if (session) detachClient(session, ws as unknown as WsLike);
      },
    };
  }),
);

async function isStreaming(session: ManagedSession): Promise<boolean> {
  try {
    const resp = await session.client.request("get_state");
    return Boolean((resp.data as AnyJson | undefined)?.isStreaming);
  } catch {
    return false;
  }
}

// --- static frontend ---------------------------------------------------------

app.use("*", async (c, next) => {
  // serve public/ statically
  const path = c.req.path === "/" ? "/index.html" : c.req.path;
  const file = Bun.file(`public${path}`);
  if (await file.exists()) {
    return new Response(file, {
      headers: { "content-type": file.type || "application/octet-stream" },
    });
  }
  await next();
});

const server = createServer((req, res) => {
  // convert Node req/res to fetch for Hono
  void (async () => {
    const url = `http://${req.headers.host}${req.url}`;
    const body = req.method === "GET" || req.method === "HEAD" ? undefined : req;
    const request = new Request(url, { method: req.method, body, headers: req.headers as any, duplex: "half" } as RequestInit);
    const response = await app.fetch(request);
    res.statusCode = response.status;
    response.headers.forEach((v, k) => res.setHeader(k, v));
    if (response.body) {
      const reader = response.body.getReader();
      void pump();
      async function pump() {
        for (;;) {
          const { done, value } = await reader.read();
          if (done) break;
          res.write(value);
        }
        res.end();
      }
    } else {
      res.end();
    }
  })();
});

injectWebSocket(server);

const port = Number(process.env.PORT ?? 6060);
server.listen(port, () => {
  console.log(`omp-web listening on http://localhost:${port}`);
});
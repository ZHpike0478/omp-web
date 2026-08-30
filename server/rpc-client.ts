/**
 * RPC client for Oh My Pi (`omp --mode rpc`).
 *
 * Implements the documented wire contract (omp://rpc.md):
 * - newline-delimited JSON over stdio
 * - protocol v2 chunk reassembly for oversized frames (with v1 fallback)
 * - request correlation via `id`
 * - event forwarding to listeners
 *
 * One instance wraps one omp subprocess = one session.
 */
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";

export type AnyJson = Record<string, unknown>;

export interface RpcClientOptions {
  /** Working directory for the omp session. */
  cwd: string;
  /** Resume a previous session by id prefix or path. */
  resume?: string;
  /** Continue the most recent session in cwd. */
  continue?: boolean;
  /** Model override. */
  model?: string;
  /** Thinking level override. */
  thinking?: string;
  /** Path to the omp binary. Defaults to "omp". */
  ompPath?: string;
  /** Called when the process exits for any reason. */
  onExit?: (code: number | null, signal: string | null) => void;
}

export class OmpRpcClient {
  private proc: ChildProcessWithoutNullStreams | null = null;
  private buffer = "";
  private seq = 0;
  private pending = new Map<
    string,
    { resolve: (v: AnyJson) => void; reject: (e: Error) => void }
  >();
  private eventListeners = new Set<(event: AnyJson) => void>();
  private protocolVersion = 1;
  private exitCode: number | null = null;
  private exited = false;
  readonly ready: Promise<void>;

  // v2 chunk reassembly state
  private chunks = new Map<
    string,
    { parts: (string | null)[]; count: number; bytes: number; maxLength: number }
  >();

  constructor(private opts: RpcClientOptions) {
    this.ready = this.start();
  }

  private async start(): Promise<void> {
    const args = ["--mode", "rpc"];
    if (this.opts.cwd) args.push("--cwd", this.opts.cwd);
    if (this.opts.resume) args.push("--resume", this.opts.resume);
    if (this.opts.continue) args.push("--continue");
    if (this.opts.model) args.push("--model", this.opts.model);
    if (this.opts.thinking) args.push("--thinking", this.opts.thinking);

    const bin = this.opts.ompPath ?? "omp";
    const proc = spawn(bin, args, {
      cwd: this.opts.cwd,
      stdio: ["pipe", "pipe", "pipe"],
      // Windows: avoid shell; omp.exe is a real executable
      windowsHide: true,
    });
    this.proc = proc;

    proc.stdout.setEncoding("utf8");
    proc.stderr.setEncoding("utf8");
    proc.stderr.on("data", (d: string) => {
      // Diagnostic only; omp writes errors here, never protocol frames.
      console.error(`[omp stderr] ${d.trimEnd()}`);
    });

    proc.on("exit", (code, signal) => {
      this.exited = true;
      this.exitCode = code;
      const err = new Error(
        `omp rpc process exited (code=${code}, signal=${signal})`,
      );
      for (const p of this.pending.values()) p.reject(err);
      this.pending.clear();
      this.opts.onExit?.(code, signal);
    });

    await new Promise<void>((resolve, reject) => {
      proc.stdout.on("data", (d: string) => {
        try {
          this.buffer += d;
          let nl: number;
          while ((nl = this.buffer.indexOf("\n")) >= 0) {
            const line = this.buffer.slice(0, nl).trim();
            this.buffer = this.buffer.slice(nl + 1);
            if (line) this.handleLine(line);
          }
        } catch (e) {
          reject(e instanceof Error ? e : new Error(String(e)));
        }
      });
      this.onReadyResolve = resolve;
      proc.once("error", reject);
    });
  }


  private readyResolved = false;
  private onReadyResolve: (() => void) | null = null;
  private markReady() {
    if (!this.readyResolved) {
      this.readyResolved = true;
      this.onReadyResolve?.();
    }
  }

  private handleLine(line: string): void {
    let frame: AnyJson;
    try {
      frame = JSON.parse(line);
    } catch {
      console.error(`[omp-web] unparseable stdout line: ${line.slice(0, 200)}`);
      return;
    }
    const type = frame.type as string;

    if (type === "ready") {
      const versions = (frame.supportedProtocolVersions as number[]) ?? [1];
      this.protocolVersion = versions.includes(2) ? 2 : 1;
      if (this.protocolVersion === 2) {
        // Opt into lossless large-frame transport
        this.send({
          id: "protocol-1",
          type: "negotiate_protocol",
          protocolVersion: 2,
        });
      }
      this.markReady();
      return;
    }

    if (type === "rpc_chunk") {
      this.handleChunk(frame);
      return;
    }

    // Correlate responses to pending commands.
    if (type === "response") {
      const id = frame.id as string | undefined;
      if (id && this.pending.has(id)) {
        const p = this.pending.get(id)!;
        this.pending.delete(id);
        if (frame.success === false) {
          p.reject(
            new Error(
              `${frame.command ?? "command"} failed: ${String(frame.error ?? "unknown")}` +
                (frame.code ? ` [${frame.code}]` : ""),
            ),
          );
        } else {
          p.resolve(frame);
        }
      }
      return;
    }

    // Everything else is an event: forward to listeners.
    for (const l of this.eventListeners) {
      try {
        l(frame);
      } catch (e) {
        console.error("[omp-web] event listener error", e);
      }
    }
  }

  private handleChunk(frame: AnyJson): void {
    const chunkId = frame.chunkId as string;
    const index = frame.index as number;
    const count = frame.count as number;
    const byteLength = frame.byteLength as number;
    const data = frame.data as string;

    if (typeof chunkId !== "string" || typeof index !== "number" || typeof count !== "number") {
      console.error("[omp-web] malformed rpc_chunk frame");
      return;
    }

    if (index === 0) {
      this.chunks.set(chunkId, {
        parts: new Array<string | null>(count).fill(null),
        count,
        bytes: 0,
        maxLength: 0,
      });
    }
    const entry = this.chunks.get(chunkId);
    if (!entry || index >= entry.parts.length || entry.parts[index] !== null) {
      console.error(`[omp-web] invalid or interleaved chunk: ${chunkId}[${index}]`);
      this.chunks.delete(chunkId);
      return;
    }
    entry.parts[index] = data;
    entry.bytes += data.length;

    if (entry.parts.some((p) => p === null)) return;
    // Complete: decode + parse
    this.chunks.delete(chunkId);
    if (entry.bytes > 67108864) {
      console.error(`[omp-web] chunk over reassembly limit: ${chunkId}`);
      return;
    }
    const raw = Buffer.from(entry.parts.join(""), "base64").toString("utf8");
    // Re-dispatch as a normal line
    this.handleLine(raw);
  }

  private send(obj: AnyJson): void {
    if (!this.proc || this.exited) {
      throw new Error("omp rpc process not running");
    }
    this.proc.stdin.write(JSON.stringify(obj) + "\n");
  }

  private nextId(): string {
    return `req_${++this.seq}`;
  }

  /** Send a command and await its correlated response. */
  request(type: string, extra: AnyJson = {}): Promise<AnyJson> {
    const id = this.nextId();
    const frame = { id, type, ...extra };
    return new Promise<AnyJson>((resolve, reject) => {
      if (this.exited) {
        reject(new Error("omp rpc process already exited"));
        return;
      }
      this.pending.set(id, { resolve, reject });
      try {
        this.send(frame);
      } catch (e) {
        this.pending.delete(id);
        reject(e instanceof Error ? e : new Error(String(e)));
      }
    });
  }

  /** Fire-and-forget (e.g. extension_ui_response frames, which have no response). */
  sendRaw(obj: AnyJson): void {
    this.send(obj);
  }

  /** Subscribe to all non-response stdout frames (events, UI requests, host tools). */
  onEvent(listener: (event: AnyJson) => void): () => void {
    this.eventListeners.add(listener);
    return () => this.eventListeners.delete(listener);
  }

  get isExited(): boolean {
    return this.exited;
  }

  get exitStatus(): number | null {
    return this.exitCode;
  }

  async dispose(): Promise<void> {
    if (this.proc && !this.exited) {
      // stdin close → omp drains and exits cleanly per spec
      this.proc.stdin.end();
      await new Promise<void>((resolve) => {
        const t = setTimeout(() => {
          try {
            this.proc?.kill();
          } catch {
            /* ignore */
          }
          resolve();
        }, 5000);
        this.proc!.once("exit", () => {
          clearTimeout(t);
          resolve();
        });
      });
    }
  }
}
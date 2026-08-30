# omp-web

A web wrapper for [Oh My Pi](https://github.com/can1357/omp) (`omp`): run coding
agent sessions in your browser, driven by the official `omp --mode rpc` JSONL
protocol over stdio.

## Architecture

```
Browser ──WS /ws/:id──► Bun + Hono server ──stdio JSONL──► omp --mode rpc (per-session subprocess)
        ──REST /api/*──►   │  · response correlation by id
                           │  · protocol v2 chunk reassembly (lossless large frames)
                           └─  event fan-out to every attached tab
```

- `server/rpc-client.ts` — omp RPC client: spawn, frame parsing, v2 chunk
  reassembly, request correlation, event subscription, clean stdin-close
  disposal.
- `server/index.ts` — Hono server: session registry (one subprocess per web
  session), REST + WebSocket bridge, static file serving.
- `server/recent.ts` — resume picker: lists saved omp sessions for a cwd by
  scanning `~/.omp/agent/sessions/` (header lines only).
- `public/` — dependency-free chat UI: streaming markdown, thinking blocks,
  tool activity feed, extension UI dialogs (confirm/input/select), model/thinking
  controls, abort, compaction.

## Run

```sh
bun install
bun run start        # http://localhost:6060
```

Options: `PORT=7070 bun run start` to change the port.

## Use

1. **New session** — spawns an `omp --mode rpc` subprocess (cwd defaults to
   the picker field, `C:/tmp` here).
2. Chat. Streaming text renders as markdown; tool runs show name + args + result
   state; thinking streams in an italic block.
3. **Resume…** — pick a saved session for a cwd; a new subprocess restores the
   full conversation.
4. Top bar: context usage, thinking level, `/compact`, Abort.

## Protocol notes

- `prompt` is acked immediately; completion is `agent_end` with
  `isTerminal !== false`.
- Oversized server frames arrive as base64 `rpc_chunk` sequences (protocol v2,
  negotiated at startup) and are reassembled with strict validation.
- Extension UI requests round-trip as `extension_ui_request`/
  `extension_ui_response` over the same WebSocket.

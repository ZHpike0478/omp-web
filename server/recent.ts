/**
 * Read recent omp sessions for a cwd by scanning the default session store
 * (~/.omp/agent/sessions/). Session directory names encode the cwd in an
 * opaque format ("C:\tmp\web" → "--C--tmp-web--"), so instead of guessing the
 * full encoding we:
 *   1. try the empirically-matching encoded dir,
 *   2. fall back to scanning all subdirs and matching the "cwd" field parsed
 *      from each session file's header line.
 * Only header metadata is parsed — never session transcript content.
 */
import { open, readdir, stat } from "node:fs/promises";
import { join } from "node:path";
import { homedir, platform } from "node:os";

export interface RecentSession {
  path: string;
  id: string | null;
  title: string | null;
  mtime: number;
}

function sessionsRoot(): string {
  return join(homedir(), ".omp", "agent", "sessions");
}

/**
 * Empirical encoding of a Windows drive path: "C:\tmp\web" → "--C--tmp-web--".
 * Verified against observed omp session dirs; other layouts fall through to
 * the global scan in readRecentSessions().
 */
function encodeCwdCandidate(cwd: string): string | null {
  const m = cwd.match(/^([A-Za-z]):[\\/]*(.*)$/);
  if (m) return `--${m[1]}--${m[2].replace(/[\\/]+/g, "-")}--`;
  return null;
}

interface HeaderMeta {
  id: string | null;
  title: string | null;
  cwd: string | null;
}

async function readHeader(path: string): Promise<HeaderMeta> {
  const meta: HeaderMeta = { id: null, title: null, cwd: null };
  const fh = await open(path, "r");
  try {
    const { buffer, bytesRead } = await fh.read(Buffer.alloc(8192), 0, 8192, 0);
    const head = buffer.toString("utf8", 0, bytesRead);
    for (const line of head.split("\n")) {
      if (!meta.id && line.includes('"type":"session"')) {
        const m = line.match(/"id":"([0-9a-f-]{36})"/);
        if (m) meta.id = m[1];
        const c = line.match(/"cwd":"((?:[^"\\]|\\.)*)"/);
        if (c) {
          try {
            meta.cwd = JSON.parse(`"${c[1]}"`) as string;
          } catch {
            meta.cwd = c[1];
          }
        }
      }
      if (!meta.title && line.includes('"type":"title"')) {
        const m = line.match(/"title":"((?:[^"\\]|\\.)*)"/);
        if (m) {
          try {
            meta.title = JSON.parse(`"${m[1]}"`) as string;
          } catch {
            meta.title = m[1];
          }
        }
      }
      if (meta.id && meta.title && meta.cwd) break;
    }
  } finally {
    await fh.close();
  }
  return meta;
}

async function listJsonl(dir: string): Promise<string[]> {
  try {
    return (await readdir(dir)).filter((f) => f.endsWith(".jsonl"));
  } catch {
    return [];
  }
}

async function loadDir(
  dir: string,
  cwdFilter: string | null,
  out: RecentSession[],
): Promise<void> {
  for (const filename of await listJsonl(dir)) {
    const path = join(dir, filename);
    let mtime = 0;
    try {
      mtime = (await stat(path)).mtimeMs;
    } catch {
      continue;
    }
    let meta: HeaderMeta;
    try {
      meta = await readHeader(path);
    } catch {
      continue;
    }
    if (cwdFilter && meta.cwd && samePath(meta.cwd, cwdFilter)) {
      out.push({ path, id: meta.id, title: meta.title, mtime });
    } else if (!cwdFilter) {
      out.push({ path, id: meta.id, title: meta.title, mtime });
    }
  }
}

function samePath(a: string, b: string): boolean {
  if (platform() === "win32") {
    return a.toLowerCase().replace(/[\\/]+/g, "/").replace(/[\\/]$/, "") ===
      b.toLowerCase().replace(/[\\/]+/g, "/").replace(/[\\/]$/, "");
  }
  return a.replace(/[\\/]$/, "") === b.replace(/[\\/]$/, "");
}

export async function readRecentSessions(cwd: string): Promise<RecentSession[]> {
  const root = sessionsRoot();
  const out: RecentSession[] = [];

  const encoded = encodeCwdCandidate(cwd);
  if (encoded) {
    await loadDir(join(root, encoded), null, out);
  }
  if (out.length === 0) {
    // Fallback: scan all session dirs, filter by header cwd field.
    let dirs: string[];
    try {
      dirs = await readdir(root);
    } catch {
      return [];
    }
    for (const d of dirs) {
      await loadDir(join(root, d), cwd, out);
    }
  }
  out.sort((a, b) => b.mtime - a.mtime);
  return out;
}
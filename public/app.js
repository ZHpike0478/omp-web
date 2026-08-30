/* omp-web frontend: WebSocket chat client for an omp RPC session. */
/// <reference lib="dom" />

const transcript = /** @type {HTMLElement} */ (document.getElementById("transcript"));
const input = /** @type {HTMLTextAreaElement} */ (document.getElementById("input"));
const sessionLabel = document.getElementById("session-label");
const modelLabel = document.getElementById("model-label");
const ctxLabel = document.getElementById("ctx-label");
const statusDot = document.getElementById("status-dot");
const abortBtn = /** @type {HTMLButtonElement} */ (document.getElementById("abort-btn"));
const thinkingSelect = /** @type {HTMLSelectElement} */ (document.getElementById("thinking-select"));
const sessionList = document.getElementById("session-list");
const newSessionBtn = /** @type {HTMLButtonElement} */ (document.getElementById("new-session"));
const resumeBtn = /** @type {HTMLButtonElement} */ (document.getElementById("resume-btn"));
const resumePicker = document.getElementById("resume-picker");
const resumeCwd = /** @type {HTMLInputElement} */ (document.getElementById("resume-cwd"));
const resumeLoad = /** @type {HTMLButtonElement} */ (document.getElementById("resume-load"));
const recentList = /** @type {HTMLUListElement} */ (document.getElementById("recent-list"));
const resumeClose = /** @type {HTMLButtonElement} */ (document.getElementById("resume-close"));
const followupMode = /** @type {HTMLInputElement} */ (document.getElementById("followup-mode"));
const compactBtn = /** @type {HTMLButtonElement} */ (document.getElementById("compact-btn"));

/** @type {WebSocket | null} */
let ws = null;
/** @type {string | null} */
let sessionId = null;

// Streaming state for the in-flight assistant turn
let streamingEl = null;      // .msg.assistant container
let textEl = null;           // rendered text container
let thinkingEl = null;       // current thinking block
/** @type {Map<string, HTMLElement>} */
let toolEls = new Map();     // toolCallId → activity element


// --- session management ------------------------------------------------------

async function createSession(opts) {
  const res = await fetch("/api/session", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(opts),
  });
  const data = await res.json();
  if (!res.ok) throw new Error(data.error ?? res.statusText);
  return data.sessionId;
}

async function refreshSessions() {
  const res = await fetch("/api/sessions");
  const data = await res.json();
  sessionList.textContent = "";
  for (const s of data.sessions ?? []) {
    const div = document.createElement("div");
    div.className = "session-item" + (s.id === sessionId ? " active" : "");
    div.textContent = `${s.id} · ${s.cwd.split(/[\\/]/).pop()}${s.exited ? " (exited)" : ""}`;
    div.title = s.cwd;
    div.onclick = () => attach(s.id);
    sessionList.appendChild(div);
  }
}

function attach(id) {
  disconnect();
  sessionId = id;
  transcript.textContent = "";
  streamingElReset();
  ws = new WebSocket(`ws://${location.host}/ws/${id}`);
  ws.onmessage = (ev) => handleFrame(JSON.parse(ev.data));
  ws.onclose = (ev) => {
    if (ev.code === 4004) {
      sysline("session no longer exists", true);
      sessionId = null;
      updateHeader();
    }
  };
  ws.onopen = () => { refreshSessions(); sendNow({ action: "get_state" }); };
  updateHeader();
}

function disconnect() {
  if (ws) { ws.onclose = null; ws.close(); ws = null; }
}

function streamingElReset() {
  streamingEl = null; textEl = null; thinkingEl = null;
  toolEls = new Map();
}

// --- transcript rendering ----------------------------------------------------

function addMsg(kind, roleLabel) {
  const div = document.createElement("div");
  div.className = `msg ${kind}`;
  const role = document.createElement("div");
  role.className = "role";
  role.textContent = roleLabel;
  div.appendChild(role);
  const body = document.createElement("div");
  body.className = "msg-body";
  div.appendChild(body);
  transcript.appendChild(div);
  transcript.scrollTop = transcript.scrollHeight;
  return body;
}

function ensureAssistantMsg() {
  if (!streamingEl) {
    streamingEl = addMsg("assistant", "assistant");
    streamingEl.classList.add("msg-assistant-text");
  }
  return streamingEl;
}

function ensureThinking() {
  const msg = ensureAssistantMsg();
  if (!thinkingEl) {
    thinkingEl = document.createElement("div");
    thinkingEl.className = "thinking-block";
    msg.appendChild(thinkingEl);
  }
  return thinkingEl;
}

function renderMarkdown(el) {
  // el.dataset.raw → rendered markdown inside a dedicated child, so tool /
  // thinking elements appended beside it are never clobbered.
  let text = el.querySelector(".md-text");
  if (!text) {
    text = document.createElement("div");
    text.className = "md-text";
    el.appendChild(text);
  }
  text.innerHTML = marked.parse(el.dataset.raw ?? "");
  // keep tool elements after text
  for (const tool of toolEls.values()) {
    if (tool.parentElement === el) el.appendChild(tool);
  }
}

let renderTimer = 0;
function scheduleRender() {
  // Throttle markdown re-render for long streams
  if (renderTimer) return;
  renderTimer = setTimeout(() => {
    renderTimer = 0;
    if (streamingEl?.dataset.raw !== undefined) renderMarkdown(streamingEl);
  }, 120);
}

function ensureToolEl(toolCallId, name) {
  let el = toolEls.get(toolCallId);
  if (!el) {
    el = document.createElement("div");
    el.className = "tool-activity running";
    el.innerHTML = `<span class="tool-name"></span> <span class="tool-detail"></span>`;
    el.querySelector(".tool-name").textContent = name;
    const msg = ensureAssistantMsg();
    msg.appendChild(el);
    toolEls.set(toolCallId, el);
    if (!textEl && streamingEl) {
      // pin tool lines after text: swap approach — append tools to message root
    }
    transcript.scrollTop = transcript.scrollHeight;
  }
  return el;
}

function toolDetailText(args) {
  try {
    const a = typeof args === "string" ? JSON.parse(args) : args;
    for (const key of ["path", "file", "command", "pattern", "url", "query"]) {
      if (typeof a?.[key] === "string") return a[key].slice(0, 90);
    }
    return "";
  } catch { return ""; }
}

function sysline(text, isError = false) {
  const div = document.createElement("div");
  div.className = "sysline" + (isError ? " error" : "");
  div.textContent = text;
  transcript.appendChild(div);
  transcript.scrollTop = transcript.scrollHeight;
}

// --- event handling ----------------------------------------------------------

function handleFrame(frame) {
  switch (frame.type) {
    case "attached": {
      updateHeader();
      sendNow({ action: "get_state" });
      break;
    }
    case "state": {
      applyState(frame.data ?? {});
      break;
    }
    case "omp_exit":
      statusDot.className = "dot err";
      sysline(`omp process exited (code=${frame.code})`, true);
      break;
    case "error":
      sysline(`[error] ${frame.action ? frame.action + ": " : ""}${frame.error}`, true);
      break;
    case "agent_start":
      statusDot.className = "dot busy";
      abortBtn.disabled = false;
      streamingElReset();
      break;
    case "message_start":
      // new assistant message begins; leave state as-is
      break;
    case "message_update": {
      const ev = frame.assistantMessageEvent ?? {};
      if (ev.type === "thinking_delta") {
        const el = ensureThinking();
        el.textContent = (el.textContent ?? "") + (ev.delta ?? "");
        transcript.scrollTop = transcript.scrollHeight;
      } else if (ev.type === "text_delta") {
        const el = ensureAssistantMsg();
        if (!textEl) {
          el.dataset.raw = el.dataset.raw ?? "";
          textEl = el;
        }
        el.dataset.raw += ev.delta ?? "";
        scheduleRender();
      }
      // toolcall_* deltas: rendered via tool_execution_* events instead
      transcript.scrollTop = transcript.scrollHeight;
      break;
    }
    case "tool_execution_start": {
      const el = ensureToolEl(frame.toolCallId ?? `t_${frame.toolName}`, frame.toolName ?? "tool");
      el.querySelector(".tool-detail").textContent = toolDetailText(frame.args);
      break;
    }
    case "tool_execution_end": {
      const el = toolEls.get(frame.toolCallId ?? "");
      if (el) {
        el.classList.remove("running");
        if (frame.result?.isError) el.classList.add("failed");
        const detail = el.querySelector(".tool-detail");
        const summary = summarizeToolResult(frame.result);
        if (summary) detail.textContent = detail.textContent + (summary ? ` → ${summary}` : "");
      }
      break;
    }
    case "assistant_end":
    case "agent_end": {
      // finalize current streaming message
      if (streamingEl) {
        renderMarkdown(streamingEl);
        streamingEl.classList.remove("streaming");
      }
      if (frame.type === "agent_end" && frame.isTerminal !== false) {
        statusDot.className = "dot idle";
        abortBtn.disabled = true;
        streamingElReset();
        sendNow({ action: "get_state" });
      }
      break;
    }
    case "message_end": {
      // flush any pending render, then reset region pointers so the next
      // message starts a fresh block without clobbering history
      if (streamingEl) renderMarkdown(streamingEl);
      textEl = null; thinkingEl = null;
      break;
    }
    case "extension_ui_request": {
      handleUiRequest(frame);
      break;
    }
    case "auto_compaction_start":
      sysline("compacting context…");
      break;
    case "auto_compaction_end":
      sysline("compaction done");
      break;
    case "auto_retry_start":
      sysline("retrying…", true);
      break;
    case "notice":
      sysline(String(frame.notice ?? frame.text ?? ""));
      break;
    default:
      break;
  }
}

function summarizeToolResult(result) {
  if (!result) return "";
  if (result.isError) {
    const c = result.content?.find?.((p) => p.type === "text");
    return `error: ${c?.text?.slice(0, 80) ?? "failed"}`;
  }
  return "done";
}

// --- extension UI requests (confirm/input/select) ----------------------------

function handleUiRequest(frame) {
  const { id, method } = frame;
  let response;
  if (method === "confirm") {
    response = { type: "extension_ui_response", id, confirmed: window.confirm(frame.message ?? "Confirm?") };
  } else if (method === "input") {
    const value = window.prompt(frame.title ?? "Input", frame.placeholder ?? "");
    response = value === null
      ? { type: "extension_ui_response", id, cancelled: true }
      : { type: "extension_ui_response", id, value };
  } else if (method === "select") {
    const options = frame.options ?? [];
    const joined = options.map((o, i) => `${i + 1}. ${o}`).join("\n");
    const pick = window.prompt(`${frame.title ?? "Select"}\n${joined}\nEnter number:`, "1");
    const idx = pick === null ? -1 : parseInt(pick, 10) - 1;
    response = (pick === null || idx < 0 || idx >= options.length)
      ? { type: "extension_ui_response", id, cancelled: true }
      : { type: "extension_ui_response", id, value: options[idx] };
  } else {
    // notify/setStatus/setWidget/setTitle/editor/open_url/cancel — ack without value
    if (method === "notify" || method === "open_url") {
      sysline(`[${method}] ${frame.message ?? frame.url ?? ""}`);
    }
    if (method === "editor" || method === "cancel") {
      sendNow({ type: "extension_ui_response", id, cancelled: true });
    }
    return;
  }
  sendNow(response);
}

function applyState(state) {
  sessionLabel.textContent = sessionId ? `session ${sessionId}` : "No session";
  const m = state.model;
  modelLabel.textContent = m ? `${m.provider ?? ""}/${m.id ?? ""}` : "";
  const cu = state.contextUsage;
  if (cu) {
    ctxLabel.textContent = `${Math.round(cu.tokens / 1000)}k / ${Math.round(cu.contextWindow / 1000)}k (${cu.percent.toFixed(0)}%)`;
  }
  if (state.thinkingLevel && [...thinkingSelect.options].some((o) => o.value === state.thinkingLevel)) {
    thinkingSelect.value = state.thinkingLevel;
  }
  const busy = Boolean(state.isStreaming || state.isCompacting);
  if (busy) { statusDot.className = "dot busy"; abortBtn.disabled = false; }
  else if (statusDot.className !== "dot err") { statusDot.className = "dot idle"; abortBtn.disabled = true; }
}

function updateHeader() {
  sessionLabel.textContent = sessionId ? `session ${sessionId}` : "No session";
}

// --- ws send helpers ---------------------------------------------------------

function sendNow(obj) {
  if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
}

function sendMessage(text) {
  if (!sessionId) {
    sysline("no active session — click 'New session'", true);
    return;
  }
  const asUser = addMsg("user", "user");
  asUser.textContent = text;
  const payload = followupMode.checked
    ? { action: "prompt", message: text, streamingBehavior: "followUp" }
    : { action: "prompt", message: text };
  sendNow(payload);
}

// --- wiring ------------------------------------------------------------------

input.addEventListener("keydown", (e) => {
  if (e.key === "Enter" && !e.shiftKey) {
    e.preventDefault();
    const text = input.value.trim();
    if (text) { input.value = ""; sendMessage(text); }
  }
});

abortBtn.onclick = () => sendNow({ action: "abort" });

thinkingSelect.onchange = () => {
  sendNow({ action: "set_thinking_level", level: thinkingSelect.value });
};

compactBtn.onclick = () => {
  if (sessionId) sendNow({ action: "compact" });
};

newSessionBtn.onclick = async () => {
  newSessionBtn.disabled = true;
  try {
    const id = await createSession({ cwd: resumeCwd.value.trim() || "C:/tmp" });
    attach(id);
  } catch (e) {
    sysline(String(e), true);
  } finally {
    newSessionBtn.disabled = false;
  }
};

resumeBtn.onclick = () => {
  resumePicker.hidden = !resumePicker.hidden;
  if (!resumePicker.hidden) { resumeCwd.value = resumeCwd.value || "C:/tmp"; loadRecent(); }
};
resumeClose.onclick = () => { resumePicker.hidden = true; };
resumeLoad.onclick = loadRecent;

async function loadRecent() {
  recentList.textContent = "";
  const cwd = resumeCwd.value.trim() || "C:/tmp";
  const res = await fetch(`/api/recent?cwd=${encodeURIComponent(cwd)}`);
  const data = await res.json();
  for (const s of data.sessions ?? []) {
    const li = document.createElement("li");
    li.textContent = `${s.title ?? s.path}`;
    li.title = s.path;
    li.onclick = async () => {
      resumePicker.hidden = true;
      try {
        const id = await createSession({ cwd, resume: s.id ?? s.path });
        attach(id);
      } catch (e) {
        sysline(String(e), true);
      }
    };
    recentList.appendChild(li);
  }
}


init();

async function init() {
  // Attach to an existing session if ?session=..., else show hint
  const params = new URLSearchParams(location.search);
  const want = params.get("session");
  if (want) {
    try { attach(want); } catch (e) { sysline(String(e), true); }
  } else {
    sysline("Welcome. Click 'New session' to start, or 'Resume…' to pick a saved one.");
  }
  refreshSessions();
  setInterval(refreshSessions, 5000);
}
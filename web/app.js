const TAIL = 262144;
const HISTORY_PAGE = 200;
const LOG_WINDOW = 5000;
const PREF = "uart-daemon-prefs-v1";

const deviceSel = document.getElementById("device");
let preferredDevice = "";
let lastPortKey = "";
let knownPorts = [];
const baudInput = document.getElementById("baud");
const bitsSel = document.getElementById("bits");
const paritySel = document.getElementById("parity");
const stopSel = document.getElementById("stop");
const flowSel = document.getElementById("flow");
const dtrBox = document.getElementById("dtr");
const rtsBox = document.getElementById("rts");
const sessionSel = document.getElementById("session");
const portBtn = document.getElementById("port");
const refreshBtn = document.getElementById("refresh");
const showTxBox = document.getElementById("show-tx");
const clearBtn = document.getElementById("clear");
const downloadBtn = document.getElementById("download");
const eolSel = document.getElementById("eol");
const lineInput = document.getElementById("line");
const sendBtn = document.getElementById("send");
const statusText = document.getElementById("status-text");
const counters = document.getElementById("counters");
const note = document.getElementById("note");
const dot = document.getElementById("dot");
const emptyEl = document.getElementById("empty");
const toastEl = document.getElementById("toast");
const termEl = document.getElementById("term");
const logEl = document.getElementById("log-view");
const hexEl = document.getElementById("hex-view");

const state = {
  socket: null,
  socketGen: 0,
  connected: false,
  booted: false,
  target: { t: "subscribe_latest" },
  requestId: 0,
  awaitingBacklog: true,
  generation: 0,
  scope: "",
  viewDevice: "",
  liveSessionId: null,
  viewedId: null,
  viewed: null,
  historyLines: [],
  historyHasMore: false,
  logHasMore: false,
  pinned: false,
  paused: false,
  lineBudget: LOG_WINDOW,
  chunkBudget: TAIL * 4,
  chunkBytes: 0,
  renderGen: 0,
  showMarker: false,
  loadingHistory: false,
  rendering: false,
  renderedChunkId: 0,
  active: false,
  activeSession: null,
  error: "",
  chunks: [],
  lines: [],
  lastChunkId: 0,
  lastLineId: 0,
  baseOffset: 0,
  truncated: false,
  clearedBefore: null,
  mode: "terminal",
  showTx: false,
};

const term = new Terminal({
  cursorBlink: true,
  fontFamily: 'ui-monospace, "Sarasa Mono SC", "Noto Sans Mono", monospace',
  fontSize: 14,
  scrollback: 10000,
  convertEol: true,
  theme: {
    background: "#0e1116",
    foreground: "#e7eef7",
    cursor: "#3ddc97",
    selectionBackground: "#2a4060",
  },
});
const fit = new FitAddon.FitAddon();
term.loadAddon(fit);
term.open(termEl);
termEl.addEventListener("wheel", (event) => {
  if (state.mode !== "terminal" || event.deltaY >= 0) return;
  pinWindow();
  if (term.buffer.active.viewportY > 0) return;
  event.preventDefault();
  requestOlderHistory();
}, { capture: true, passive: false });
logEl.addEventListener("wheel", (event) => {
  if (state.mode !== "log" || event.deltaY >= 0) return;
  pinWindow();
  if (logEl.scrollTop > 0) return;
  event.preventDefault();
  requestOlderHistory();
}, { capture: true, passive: false });
term.onData((data) => {
  if (!canSend() || !data) return;
  send({ t: "write_text", text: data });
});
term.onBinary((data) => {
  if (!canSend() || !data) return;
  const bytes = new Uint8Array(data.length);
  for (let i = 0; i < data.length; i++) bytes[i] = data.charCodeAt(i) & 0xff;
  send({ t: "write_b64", b64: b64FromBytes(bytes) });
});

loadPrefs();
applyMode();
// Toolbar wrapping and status updates can resize the terminal without a window resize.
new ResizeObserver(() => {
  if (state.mode === "terminal" && termEl.clientHeight > 0) fit.fit();
}).observe(termEl);
connect();
refreshPorts();
refreshSessions();
poll();
setInterval(() => {
  poll();
}, 1000);
setInterval(refreshSessions, 5000);

document.querySelectorAll(".modes button").forEach((button) => {
  button.addEventListener("click", () => {
    state.mode = button.dataset.mode;
    savePrefs();
    applyMode();
    paint(true);
  });
});

refreshBtn.addEventListener("click", refreshPorts);
portBtn.addEventListener("click", () => {
  if (state.active) closePort();
  else openPort();
});
showTxBox.addEventListener("change", () => {
  state.showTx = showTxBox.checked;
  savePrefs();
  if (state.mode === "terminal") renderTerminal();
});
clearBtn.addEventListener("click", () => {
  state.clearedBefore = state.lastChunkId;
  renderTerminal();
});
document.getElementById("latest-window").addEventListener("click", () => {
  state.scope = "";
  subscribe(state.target);
});
downloadBtn.addEventListener("click", downloadLog);
sendBtn.addEventListener("click", sendLine);
lineInput.addEventListener("keydown", (event) => {
  if (event.key === "Enter") {
    event.preventDefault();
    sendLine();
  }
});
sessionSel.addEventListener("change", () => {
  if (sessionSel.value === "latest") {
    subscribe({ t: "subscribe_latest" });
  } else {
    subscribe({ t: "subscribe", session_id: Number(sessionSel.value) });
  }
});
deviceSel.addEventListener("change", () => {
  savePrefs();
  applyPortFrame(deviceSel.value);
  viewDevice(deviceSel.value);
});
for (const el of [baudInput, bitsSel, paritySel, stopSel, flowSel, dtrBox, rtsBox, eolSel]) {
  el.addEventListener("change", savePrefs);
}

function connect() {
  if (state.socket) {
    state.socket.onclose = null;
    state.socket.close();
  }
  const gen = ++state.socketGen;
  const proto = location.protocol === "https:" ? "wss" : "ws";
  const socket = new WebSocket(`${proto}://${location.host}/ws`);
  state.socket = socket;
  socket.onopen = () => {
    if (gen !== state.socketGen) return;
    state.connected = true;
    subscribe(state.target);
    renderStatus();
  };
  socket.onmessage = (event) => {
    if (gen !== state.socketGen) return;
    let msg;
    try {
      msg = JSON.parse(event.data);
    } catch (err) {
      return;
    }
    onMessage(msg);
  };
  socket.onclose = () => {
    if (gen !== state.socketGen) return;
    state.connected = false;
    renderStatus();
    setTimeout(connect, 800);
  };
}

function send(obj) {
  if (!state.socket || state.socket.readyState !== WebSocket.OPEN) return;
  state.socket.send(JSON.stringify(obj));
}

function subscribe(target) {
  state.target = target;
  state.awaitingBacklog = true;
  state.generation++;
  state.liveSessionId = null;
  state.loadingHistory = false;
  send({ ...target, request_id: ++state.requestId, max_bytes: TAIL });
}

// Only retain an older prefix if the two windows share a real row (IDs may be sparse).
function overlapPrefix(old, incoming) {
  if (!incoming.length) return [];
  const index = old.findIndex(item => item.id === incoming[0].id);
  return index > 0 ? old.slice(0, index) : [];
}

function onMessage(msg) {
  if (msg.t === "backlog") applyBacklog(msg);
  else if (msg.t === "chunk") appendChunk(msg);
  else if (msg.t === "lines") appendLines(msg);
  else if (msg.t === "session") onSession(msg);
  else if (msg.t === "ports") refreshPorts();
  else if (msg.t === "error") {
    state.error = msg.message || "出错了";
    renderStatus();
  }
}

function applyBacklog(msg) {
  if (msg.request_id !== state.requestId) return;
  state.awaitingBacklog = false;
  const gen = ++state.generation;
  const scope = state.target.t === "subscribe" ? `session:${msg.session?.id}` : `device:${msg.device}`;
  const same = scope === state.scope;
  const sameSession = same && state.viewedId === msg.session?.id;
  const oldFloor = same && state.lines[0]?.id;
  const oldChunkFloor = sameSession && state.chunks[0]?.id;
  const historyFloor = same && state.pinned && state.historyLines[0]?.id;
  const historyBudget = state.historyLines.length + LOG_WINDOW;
  const oldOffset = state.baseOffset;
  const oldTruncated = state.truncated;
  const wasCleared = sameSession ? state.clearedBefore : null;
  state.scope = scope;
  state.loadingHistory = false;
  if (!same) state.pinned = false;
  state.paused = false;
  state.booted = true;
  state.viewed = msg.session || null;
  state.viewDevice = msg.device || "";
  state.showMarker = !!msg.show_marker;
  state.viewedId = msg.session?.id ?? null;
  state.liveSessionId = msg.active_session_id === state.viewedId ? state.viewedId : null;
  const incoming = msg.history_lines || [];
  const older = same ? overlapPrefix(state.historyLines, incoming) : [];
  state.historyLines = older.concat(incoming);
  if (!older.length) state.historyHasMore = !!msg.history_has_more;
  // The text timeline and the raw terminal have different units and different cursors.
  // Never attach previous sessions immediately before a truncated active-session tail.
  const recent = msg.lines_have_more ? msg.lines : incoming.concat(msg.lines || []);
  const prefix = same ? overlapPrefix(state.lines, recent) : [];
  const previousLength = same ? state.lines.length : 0;
  state.lines = prefix.concat(recent);
  if (!prefix.length) state.logHasMore = !!(msg.lines_have_more || msg.history_has_more);
  const chunks = (msg.chunks || []).map(decodeChunk);
  const rawPrefix = sameSession ? overlapPrefix(state.chunks, chunks) : [];
  state.chunks = rawPrefix.concat(chunks);
  state.chunkBytes = state.chunks.reduce((sum, c) => sum + c.bytes.length, 0);
  state.baseOffset = rawPrefix.length ? oldOffset : Number(msg.base_offset || 0);
  state.truncated = rawPrefix.length ? oldTruncated : !!msg.truncated;
  state.lastChunkId = state.chunks.at(-1)?.id || 0;
  state.lastLineId = state.lines.at(-1)?.id || 0;
  state.clearedBefore = wasCleared;
  state.lineBudget = state.pinned ? Math.max(LOG_WINDOW, previousLength + LOG_WINDOW) : LOG_WINDOW;
  state.chunkBudget = Math.max(TAIL * 4, state.chunkBytes);
  if (msg.session && msg.active_session_id && msg.active_session_id === msg.session.id) {
    state.active = true;
    state.activeSession = msg.session;
  }
  if (state.viewDevice && [...deviceSel.options].some((opt) => opt.value === state.viewDevice)) {
    deviceSel.value = state.viewDevice;
    preferredDevice = state.viewDevice;
  }
  paint(true);
  renderStatus();
  syncSessionSelect();
  restoreWindow(gen, oldFloor, oldChunkFloor, historyFloor, historyBudget);
}

function appendChunk(msg) {
  if (!state.liveSessionId || msg.session_id !== state.liveSessionId) return;
  if (msg.id <= state.lastChunkId) return;
  if (state.paused) return;
  const chunk = decodeChunk(msg);
  state.chunks.push(chunk);
  state.chunkBytes += chunk.bytes.length;
  state.lastChunkId = chunk.id;
  trimChunks();
  if (state.mode === "terminal" && chunk.id > state.renderedChunkId && (state.showTx || chunk.dir === "rx")) {
    term.write(chunk.bytes);
    state.renderedChunkId = chunk.id;
  }
  if (state.mode === "hex") renderHex();
  updateEmpty();
  renderStatus();
}

function appendLines(msg) {
  if (!state.liveSessionId || msg.session_id !== state.liveSessionId) return;
  if (state.paused) return;
  let changed = false;
  for (const line of msg.lines || []) {
    if (line.id <= state.lastLineId) continue;
    state.lines.push(line);
    state.lastLineId = line.id;
    changed = true;
  }
  if (state.lines.length > state.lineBudget) {
    if (state.pinned && state.mode === "log") pauseWindow();
    else {
      state.lines.splice(0, state.lines.length - state.lineBudget);
      state.logHasMore = true;
    }
  }
  if (changed && state.mode === "log") renderLog();
  updateEmpty();
}

function onSession(msg) {
  state.active = !!msg.active;
  if (msg.session) state.activeSession = msg.session;
  else if (!msg.active) state.activeSession = null;
  if (msg.error) state.error = msg.error;
  else if (msg.active) state.error = "";
  if (msg.active && msg.session && msg.session.id !== state.liveSessionId &&
      (state.target.t === "subscribe_latest" ||
       (state.target.t === "subscribe_device" && devKey(msg.session.device) === devKey(state.target.device)))) {
    subscribe(state.target);
  }
  renderStatus();
  refreshSessions();
}

function paint(rebuildTerminal) {
  if (state.mode === "terminal" && rebuildTerminal) renderTerminal();
  if (state.mode === "log") renderLog();
  if (state.mode === "hex") renderHex();
  updateEmpty();
}

function renderTerminal(options) {
  const gen = ++state.renderGen;
  const cleared = state.clearedBefore !== null;
  const history = state.truncated || cleared ? [] : state.historyLines;
  const chunks = state.chunks.filter(c => c.id > (state.clearedBefore ?? 0) && (state.showTx || c.dir === "rx"));
  const lineAnchor = options?.anchorId;
  const chunkAnchor = options?.chunkAnchor;
  const split = lineAnchor == null ? (chunkAnchor == null ? 0 : history.length) :
    history.filter(line => line.id < lineAnchor).length;
  const prefix = historyText(history.slice(0, split), false);
  const suffix = historyText(history.slice(split), !state.truncated && !cleared);
  const cut = chunkAnchor == null ? 0 : chunks.filter(c => c.id < chunkAnchor).length;
  // Keep manually loaded pages in xterm's scrollback too (a chunk may contain many short lines).
  if (state.pinned) {
    let rows = history.length + term.rows;
    for (const c of chunks) for (const b of c.bytes) if (b === 10) rows++;
    term.options.scrollback = Math.max(term.options.scrollback, rows);
  } else if (term.options.scrollback !== 10000) term.options.scrollback = 10000;
  let anchorRow = 0;
  state.rendering = true;
  const anchor = () => { anchorRow = term.buffer.active.baseY + term.buffer.active.cursorY; };
  // Queue reset, history and the captured byte window synchronously on xterm's one write queue.
  // Later chunks are enqueued after them. No callback may write stale bytes or advance the cursor.
  term.write("\x1bc" + prefix, anchor);
  if (suffix) term.write(suffix);
  if (cut) term.write(concat(chunks.slice(0, cut).map(c => c.bytes)), anchor);
  const finish = () => {
    if (gen !== state.renderGen) return;
    state.rendering = false;
    if (options?.previousBase != null) term.scrollToLine(Math.max(0, term.buffer.active.baseY - options.previousBase));
    else if (options) term.scrollToLine(anchorRow);
    else term.scrollToBottom();
  };
  state.renderedChunkId = state.lastChunkId;
  term.write(concat(chunks.slice(cut).map(c => c.bytes)), finish);
}

function historyText(lines, withMarker) {
  const rows = lines || state.historyLines;
  let text = "";
  for (const line of rows) {
    if (!state.showTx && line.dir === "tx") continue;
    text += line.text + "\r\n";
  }
  if (withMarker && state.showMarker) text += "\x1b[90m—— 以上是历史数据 ——\x1b[0m\r\n";
  return text;
}

function viewDevice(path) {
  if (!path) return;
  subscribe({ t: "subscribe_device", device: path });
}

let toastTimer = 0;

function showToast(message) {
  toastEl.textContent = message;
  toastEl.classList.remove("hidden");
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => toastEl.classList.add("hidden"), 1600);
}

function requestOlderHistory() {
  if (state.awaitingBacklog || state.loadingHistory || (state.mode === "terminal" && state.rendering)) return;
  if (state.mode === "terminal" && term.buffer.active.baseY >= term.options.scrollback) {
    // The local byte window can contain more short/wrapped lines than xterm's default ring.
    // Reveal that window first, even if the DB has no preceding page.
    const previousBase = term.buffer.active.baseY;
    term.options.scrollback *= 2;
    renderTerminal({ previousBase });
    return;
  }
  const kind = state.mode === "log" ? "log" : state.truncated ? "raw" : "history";
  if (!(kind === "log" ? state.logHasMore : kind === "raw" || state.historyHasMore)) {
    showToast("没有更多历史数据");
    return;
  }
  loadPage(kind, state.generation, true);
}

function pinWindow() {
  if (state.pinned || !state.booted) return;
  state.pinned = true;
  renderStatus();
}

async function loadPage(kind, gen, manual) {
  const raw = kind === "raw";
  const log = kind === "log";
  const anchorId = (raw ? state.chunks : log ? state.lines : state.historyLines)[0]?.id;
  if (!anchorId || gen !== state.generation || state.loadingHistory) return false;
  state.loadingHistory = true;
  try {
    const query = new URLSearchParams({ before_id: String(anchorId) });
    if (raw || state.target.t === "subscribe") query.set("session_id", state.viewedId);
    else query.set("device", state.viewDevice);
    if (!log && !raw && state.showMarker) query.set("exclude_session", state.viewedId);
    query.set(raw ? "max_bytes" : "limit", raw ? TAIL : HISTORY_PAGE);
    const res = await fetch(`/api/${raw ? "chunks" : "lines"}?${query}`);
    if (!res.ok) throw new Error(`读取历史失败：HTTP ${res.status}`);
    const body = await res.json();
    if (gen !== state.generation) return false;
    if (!body.ok) throw new Error(body.error || "读取历史失败");
    // A sliding live window may have evicted the anchor while HTTP was in flight.
    if ((raw ? state.chunks : log ? state.lines : state.historyLines)[0]?.id !== anchorId) return false;
    if (raw) {
      const page = body.chunks.map(decodeChunk);
      state.chunks = page.concat(state.chunks);
      state.chunkBytes += page.reduce((n, c) => n + c.bytes.length, 0);
      if (manual) state.chunkBudget = Math.max(state.chunkBudget, state.chunkBytes + TAIL);
      if (page.length) state.baseOffset = Number(body.base_offset);
      state.truncated = body.truncated;
    } else if (log) {
      state.lines = body.lines.concat(state.lines);
      state.logHasMore = body.has_more;
      if (manual) state.lineBudget = Math.max(state.lineBudget, state.lines.length + HISTORY_PAGE);
    } else {
      state.historyLines = body.lines.concat(state.historyLines);
      state.historyHasMore = body.has_more;
    }
    if (state.mode === "terminal" && !log) renderTerminal(manual ? (raw ? { chunkAnchor: anchorId } : { anchorId }) : undefined);
    if (state.mode === "log" && log) renderLog(manual ? { anchorId } : undefined);
    updateEmpty();
    return true;
  } catch (err) {
    if (gen === state.generation) showToast(`${err}，可上翻重试`);
    return false;
  } finally {
    if (gen === state.generation) state.loadingHistory = false;
  }
}

// On reconnect, refill from the DB up to the formerly visible window, without joining disjoint
// arrays. Long outages remain pageable rather than downloading an unbounded capture on connect.
async function restoreWindow(gen, lineFloor, chunkFloor, historyFloor, historyBudget) {
  while (gen === state.generation && lineFloor && state.logHasMore &&
         state.lines[0]?.id > lineFloor && state.lines.length < state.lineBudget) {
    if (!await loadPage("log", gen, false)) break;
  }
  while (gen === state.generation && chunkFloor && state.truncated &&
         state.chunks[0]?.id > chunkFloor && state.chunkBytes < state.chunkBudget) {
    if (!await loadPage("raw", gen, false)) break;
  }
  while (gen === state.generation && historyFloor && state.historyHasMore &&
         state.historyLines[0]?.id > historyFloor && state.historyLines.length < historyBudget) {
    if (!await loadPage("history", gen, false)) break;
  }
}

function pauseWindow() {
  state.paused = true;
  renderStatus();
}

function devKey(path) {
  if (!path) return "";
  const com = comName(path);
  if (com) return "com:" + com;
  const parts = String(path).split("/").filter(Boolean);
  return "path:" + (parts[parts.length - 1] || "");
}

function comName(path) {
  const match = /^(?:\\\\\.\\)?(COM[0-9]+)$/i.exec(path);
  return match ? match[1].toUpperCase() : "";
}

function renderLog(options) {
  const anchorId = options && Number.isFinite(options.anchorId) ? options.anchorId : null;
  const stick = anchorId == null && nearBottom(logEl);
  const format = (line) => {
    if (!line.formatted) {
      const dir = (line.dir === "tx" ? "TX" : "RX") + (line.broken ? "*" : "");
      line.formatted = `${fmtNs(line.start_wall_ns)}  ${dir}  #${line.start_chunk_id}:${line.start_off}..#${line.end_chunk_id}:${line.end_off}  ${line.text}`;
    }
    return line.formatted;
  };
  const parts = state.lines.map(format);
  const firstLive = state.lines.findIndex(line => line.session_id === state.viewedId);
  const marker = firstLive < 0 ? parts.length : firstLive;
  if (state.showMarker) parts.splice(marker, 0, "—— 以上是历史数据 ——");
  logEl.textContent = parts.join("\n");
  if (anchorId != null) {
    let index = state.lines.findIndex((line) => line.id === anchorId);
    if (state.showMarker && marker <= index) index++;
    const height = parseFloat(getComputedStyle(logEl).lineHeight);
    logEl.scrollTop = Math.max(0, index) * height;
  } else if (stick) {
    logEl.scrollTop = logEl.scrollHeight;
  }
}

function renderHex() {
  const stick = nearBottom(hexEl);
  let addr = state.baseOffset;
  let text = "";
  for (const chunk of state.chunks) {
    const dir = (chunk.dir || "rx").toUpperCase();
    text += `#${chunk.id}  ${dir}  ${fmtNs(chunk.ts_wall_ns)}  ${chunk.bytes.length} B`;
    if (chunk.source) text += `  ${chunk.source}`;
    text += "\n";
    text += hexDump(chunk.bytes, addr);
    text += "\n";
    addr += chunk.bytes.length;
  }
  hexEl.textContent = text;
  if (stick) hexEl.scrollTop = hexEl.scrollHeight;
}

function updateEmpty() {
  const has = state.mode === "log" ? state.lines.length : state.chunks.length || (state.mode === "terminal" && state.historyLines.length);
  emptyEl.classList.toggle("hidden", has > 0);
  if (has) return;
  if (!state.booted) emptyEl.textContent = "正在载入最近的记录…";
  else if (state.error) emptyEl.textContent = state.error;
  else emptyEl.textContent = "这一段还没有数据。选好串口和波特率后点「打开」。";
}

function renderStatus() {
  const viewing = state.viewed;
  const liveHere = !!(
    state.active &&
    viewing &&
    state.activeSession &&
    viewing.id === state.activeSession.id
  );
  dot.className = "dot" + (state.error && !state.active ? " err" : liveHere ? " on" : "");
  if (!state.connected) statusText.textContent = "与 daemon 断开，正在重连…";
  else if (!state.booted) statusText.textContent = "正在载入…";
  else if (liveHere) {
    statusText.textContent = `记录中 · ${viewing.device} @ ${viewing.baud} ${viewing.frame} · 会话 #${viewing.id}`;
  } else if (viewing) {
    statusText.textContent = `历史会话 #${viewing.id} · ${viewing.device} @ ${viewing.baud} ${viewing.frame} · 只读`;
  } else statusText.textContent = "还没有记录";

  const rx = liveHere ? state.activeSession.rx_bytes || 0 : viewing ? viewing.rx_bytes || 0 : 0;
  const tx = liveHere ? state.activeSession.tx_bytes || 0 : viewing ? viewing.tx_bytes || 0 : 0;
  const last = liveHere ? state.activeSession.last_rx_wall_ns : null;
  counters.textContent = `RX ${fmtBytes(rx)} · TX ${fmtBytes(tx)}` + (last ? ` · 最近接收 ${fmtNs(last)}` : "");
  note.textContent = state.error || (state.paused ? "已固定历史窗口，采集仍在继续。点「返回最新」恢复实时显示。" : state.truncated ? "正在显示最近一段，可上翻加载更早记录。" : "");
  document.getElementById("latest-window").hidden = !state.pinned;
  const sendOk = canSend();
  lineInput.disabled = !sendOk;
  sendBtn.disabled = !sendOk;
  syncPortButton();
}

function canSend() {
  return !!(
    state.connected &&
    state.active &&
    state.viewed &&
    state.activeSession &&
    state.liveSessionId === state.viewed.id &&
    state.viewed.id === state.activeSession.id
  );
}

async function openPort() {
  const device = deviceSel.value.trim();
  const baud = Number(baudInput.value);
  if (!device) return setError("先选择串口");
  if (!Number.isFinite(baud) || baud <= 0) return setError("波特率无效");
  setBusy(true);
  savePrefs();
  try {
    const res = await fetch("/api/session", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        device,
        baud,
        data_bits: Number(bitsSel.value),
        parity: paritySel.value,
        stop_bits: stopSel.value,
        flow: flowSel.value,
        dtr: dtrBox.checked,
        rts: rtsBox.checked,
      }),
    });
    const body = await res.json();
    if (!res.ok || body.ok === false) {
      setError(body.error || "打开失败");
      return;
    }
    state.error = "";
    subscribe({ t: "subscribe_latest" });
    term.focus();
  } catch (err) {
    setError(String(err));
  } finally {
    setBusy(false);
    refreshPorts();
    refreshSessions();
    poll();
  }
}

async function closePort() {
  setBusy(true);
  try {
    const res = await fetch("/api/session", { method: "DELETE" });
    const body = await res.json();
    if (!res.ok || body.ok === false) setError(body.error || "关闭失败");
  } catch (err) {
    setError(String(err));
  } finally {
    setBusy(false);
    poll();
    refreshSessions();
  }
}

function sendLine() {
  if (!canSend()) return;
  const suffix = eolSel.value === "lf" ? "\n" : eolSel.value === "crlf" ? "\r\n" : "\r";
  send({ t: "write_text", text: lineInput.value + suffix });
  lineInput.value = "";
}

async function refreshPorts() {
  try {
    const res = await fetch("/api/ports");
    const body = await res.json();
    fillPorts(body.ports || []);
  } catch (err) {
    setError(String(err));
  }
}

function fillPorts(ports) {
  knownPorts = ports;
  const key = ports.map((port) => `${port.path}|${port.label}`).join("\n");
  const wanted = deviceSel.value || preferredDevice;
  if (key === lastPortKey && [...deviceSel.options].some((opt) => opt.value === wanted)) return;
  lastPortKey = key;
  deviceSel.replaceChildren();
  if (!ports.length) {
    const empty = document.createElement("option");
    empty.value = "";
    empty.textContent = "没有串口";
    deviceSel.appendChild(empty);
    return;
  }
  for (const port of ports) {
    const opt = document.createElement("option");
    opt.value = port.path;
    opt.textContent = port.label || port.name;
    deviceSel.appendChild(opt);
  }
  const match = ports.find((port) => {
    if (port.path === wanted) return true;
    const com = comName(port.path);
    return com ? com === comName(wanted) : wanted.endsWith("/" + port.name);
  });
  deviceSel.value = match ? match.path : ports[0].path;
  preferredDevice = deviceSel.value;
}

async function refreshSessions() {
  try {
    const res = await fetch("/api/sessions?limit=50");
    const body = await res.json();
    const previous = sessionSel.value;
    sessionSel.replaceChildren();
    const latest = document.createElement("option");
    latest.value = "latest";
    latest.textContent = "最近 / 当前";
    sessionSel.appendChild(latest);
    for (const session of body.sessions || []) {
      const opt = document.createElement("option");
      opt.value = String(session.id);
      const mark = session.active ? " · 进行中" : "";
      opt.textContent = `#${session.id} ${session.device} @ ${session.baud} ${session.frame}${mark}`;
      sessionSel.appendChild(opt);
    }
    const want = String(state.target.session_id || "latest");
    sessionSel.value = [...sessionSel.options].some((opt) => opt.value === want) ? want : previous || "latest";
  } catch (err) {
    /* 列表刷新失败不打断终端 */
  }
}

async function poll() {
  try {
    const res = await fetch("/api/session");
    const body = await res.json();
    state.active = !!body.active;
    state.activeSession = body.session || null;
    if (body.error) state.error = body.error;
    else if (body.active) state.error = "";
    renderStatus();
  } catch (err) {
    state.connected = false;
    renderStatus();
  }
}

async function downloadLog() {
  if (!state.viewedId) return setError("没有可下载的记录");
  const res = await fetch(`/api/sessions/${state.viewedId}/log.txt`);
  if (!res.ok) return setError("下载失败");
  const blob = await res.blob();
  const link = document.createElement("a");
  link.href = URL.createObjectURL(blob);
  link.download = `uart-session-${state.viewedId}.log`;
  link.click();
  URL.revokeObjectURL(link.href);
}

function applyMode() {
  document.querySelectorAll(".modes button").forEach((button) => {
    button.classList.toggle("on", button.dataset.mode === state.mode);
  });
  termEl.classList.toggle("hidden", state.mode !== "terminal");
  logEl.classList.toggle("hidden", state.mode !== "log");
  hexEl.classList.toggle("hidden", state.mode !== "hex");
}

function syncSessionSelect() {
  const want = String(state.target.session_id || "latest");
  if ([...sessionSel.options].some((opt) => opt.value === want)) sessionSel.value = want;
}

function applyPortFrame(path) {
  const port = knownPorts.find((item) => item.path === path);
  if (!port || port.baud == null) return;
  baudInput.value = port.baud;
  if (port.data_bits) bitsSel.value = String(port.data_bits);
  if (port.parity) paritySel.value = port.parity;
  if (port.stop_bits) stopSel.value = port.stop_bits;
  if (port.flow) flowSel.value = port.flow;
  dtrBox.checked = !!port.dtr;
  rtsBox.checked = !!port.rts;
}

function setError(message) {
  const text = String(message);
  state.error = text.includes("Failed to fetch") ? "连不上 daemon" : text;
  renderStatus();
}

let portBusy = false;

function syncPortButton() {
  const running = !!state.active;
  portBtn.textContent = running ? "关闭" : "打开";
  portBtn.classList.toggle("primary", !running);
  portBtn.classList.toggle("stop", running);
  portBtn.disabled = portBusy || !state.connected;
  portBtn.title = running ? "关闭串口，停止记录" : "按当前参数打开串口";
}

function setBusy(busy) {
  portBusy = busy;
  syncPortButton();
}

syncPortButton();

function trimChunks() {
  if (state.chunkBytes > state.chunkBudget && state.pinned && state.mode === "terminal") {
    pauseWindow();
    return;
  }
  while (state.chunkBytes > state.chunkBudget && state.chunks.length > 1) {
    const dropped = state.chunks.shift();
    state.chunkBytes -= dropped.bytes.length;
    state.baseOffset += dropped.bytes.length;
    state.truncated = true;
  }
}

function decodeChunk(msg) {
  return {
    id: msg.id,
    session_id: msg.session_id,
    dir: msg.dir,
    ts_wall_ns: msg.ts_wall_ns,
    ts_mono_ns: msg.ts_mono_ns,
    source: msg.source || null,
    bytes: bytesFromB64(msg.b64 || ""),
  };
}

function bytesFromB64(b64) {
  if (!b64) return new Uint8Array();
  const raw = atob(b64);
  const out = new Uint8Array(raw.length);
  for (let i = 0; i < raw.length; i++) out[i] = raw.charCodeAt(i);
  return out;
}

function b64FromBytes(bytes) {
  let raw = "";
  for (let i = 0; i < bytes.length; i++) raw += String.fromCharCode(bytes[i]);
  return btoa(raw);
}

function concat(parts) {
  let size = 0;
  for (const part of parts) size += part.length;
  const out = new Uint8Array(size);
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.length;
  }
  return out;
}

function fmtNs(nsStr) {
  if (!nsStr) return "—";
  let ns;
  try { ns = BigInt(nsStr); } catch (err) { return String(nsStr); }
  const sec = ns / 1000000000n;
  const frac = (ns % 1000000000n).toString().padStart(9, "0");
  const date = new Date(Number(sec) * 1000);
  const pad = (n) => String(n).padStart(2, "0");
  return `${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}.${frac}`;
}

function fmtBytes(n) {
  n = Number(n) || 0;
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / 1024 / 1024).toFixed(2)} MB`;
}

function hexDump(bytes, base) {
  let out = "";
  for (let i = 0; i < bytes.length; i += 16) {
    const slice = bytes.subarray(i, Math.min(i + 16, bytes.length));
    const addr = (base + i).toString(16).padStart(8, "0");
    let hex = "";
    let ascii = "";
    for (let j = 0; j < 16; j++) {
      if (j < slice.length) {
        const byte = slice[j];
        hex += byte.toString(16).padStart(2, "0") + " ";
        ascii += byte >= 32 && byte < 127 ? String.fromCharCode(byte) : ".";
      } else hex += "   ";
    }
    out += `${addr}  ${hex} ${ascii}\n`;
  }
  return out;
}

function nearBottom(el) {
  return el.scrollHeight - el.scrollTop - el.clientHeight < 48;
}

function loadPrefs() {
  let prefs = {};
  try { prefs = JSON.parse(localStorage.getItem(PREF) || "{}"); } catch (err) { prefs = {}; }
  if (prefs.device && !prefs.device.includes("/by-id/")) preferredDevice = prefs.device;
  if (prefs.baud) baudInput.value = prefs.baud;
  if (prefs.bits) bitsSel.value = prefs.bits;
  if (prefs.parity) paritySel.value = prefs.parity;
  if (prefs.stop) stopSel.value = prefs.stop;
  if (prefs.flow) flowSel.value = prefs.flow;
  dtrBox.checked = !!prefs.dtr;
  rtsBox.checked = !!prefs.rts;
  if (prefs.eol) eolSel.value = prefs.eol;
  if (prefs.mode) state.mode = prefs.mode;
  state.showTx = !!prefs.showTx;
  showTxBox.checked = state.showTx;
}

function savePrefs() {
  const prefs = {
    device: deviceSel.value.trim(),
    baud: baudInput.value.trim(),
    bits: bitsSel.value,
    parity: paritySel.value,
    stop: stopSel.value,
    flow: flowSel.value,
    dtr: dtrBox.checked,
    rts: rtsBox.checked,
    eol: eolSel.value,
    mode: state.mode,
    showTx: state.showTx,
  };
  localStorage.setItem(PREF, JSON.stringify(prefs));
}

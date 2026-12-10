const TAIL = 262144;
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
  followLive: true,
  viewDevice: "",
  liveSessionId: null,
  viewedId: null,
  viewed: null,
  historyLines: [],
  historyHasMore: false,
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
  clearedBefore: 0,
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
  if (term.buffer.active.viewportY > 0) return;
  event.preventDefault();
  requestOlderHistory();
}, { capture: true, passive: false });
logEl.addEventListener("wheel", (event) => {
  if (state.mode !== "log" || event.deltaY >= 0) return;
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
fitSoon();
window.addEventListener("resize", fitSoon);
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
    fitSoon();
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
  term.reset();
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
    state.followLive = true;
    send({ t: "subscribe_latest", max_bytes: TAIL });
  } else {
    state.followLive = false;
    state.viewedId = Number(sessionSel.value);
    send({ t: "subscribe", session_id: state.viewedId, max_bytes: TAIL });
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
    if (!state.followLive && state.viewedId) {
      send({ t: "subscribe", session_id: state.viewedId, max_bytes: TAIL });
    } else {
      send({ t: "subscribe_latest", max_bytes: TAIL });
    }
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
  const previousDevice = state.viewDevice;
  state.booted = true;
  state.viewed = msg.session || null;
  state.viewDevice = msg.device || (msg.session && msg.session.device) || state.viewDevice;
  state.showMarker = !!msg.show_marker;
  state.liveSessionId = state.showMarker && msg.session ? msg.session.id : null;
  state.viewedId = state.liveSessionId;
  const incoming = msg.history_lines || [];
  const sameDevice = previousDevice && devKey(previousDevice) === devKey(state.viewDevice);
  // 串口还在刷的时候，滞后的 backlog 会重发最近一页。已经翻出来的更早行按 id 留住，避免接缝被冲掉。
  if (sameDevice && state.historyLines.length && incoming.length) {
    const floor = incoming[0].id;
    const byId = new Map();
    for (const line of state.historyLines) {
      if (line.id < floor) byId.set(line.id, line);
    }
    for (const line of incoming) byId.set(line.id, line);
    const keptOlder = [...byId.keys()].some((id) => id < floor);
    state.historyLines = [...byId.values()].sort((a, b) => a.id - b.id);
    if (!keptOlder) state.historyHasMore = !!msg.history_has_more;
  } else {
    state.historyLines = incoming;
    state.historyHasMore = !!msg.history_has_more;
  }
  state.chunks = (msg.chunks || []).map(decodeChunk);
  state.lines = msg.lines || [];
  state.lastChunkId = state.chunks.reduce((max, chunk) => Math.max(max, chunk.id), 0);
  state.lastLineId = state.lines.reduce((max, line) => Math.max(max, line.id), 0);
  state.baseOffset = Number(msg.base_offset || 0);
  state.truncated = !!msg.truncated;
  state.clearedBefore = 0;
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
}

function appendChunk(msg) {
  if (!state.liveSessionId || msg.session_id !== state.liveSessionId) return;
  if (msg.id <= state.lastChunkId) return;
  const chunk = decodeChunk(msg);
  state.chunks.push(chunk);
  state.lastChunkId = chunk.id;
  trimChunks();
  if (!state.rendering && state.mode === "terminal" && chunk.id > state.renderedChunkId && (state.showTx || chunk.dir === "rx")) {
    term.write(chunk.bytes);
    state.renderedChunkId = chunk.id;
  }
  if (state.mode === "hex") renderHex();
  updateEmpty();
  renderStatus();
}

function appendLines(msg) {
  if (!state.liveSessionId || msg.session_id !== state.liveSessionId) return;
  let changed = false;
  for (const line of msg.lines || []) {
    if (line.id <= state.lastLineId) continue;
    state.lines.push(line);
    state.lastLineId = line.id;
    changed = true;
  }
  if (state.lines.length > 5000) state.lines.splice(0, state.lines.length - 5000);
  if (changed && state.mode === "log") renderLog();
  updateEmpty();
}

function onSession(msg) {
  state.active = !!msg.active;
  if (msg.session) state.activeSession = msg.session;
  else if (!msg.active) state.activeSession = null;
  if (msg.error) state.error = msg.error;
  else if (msg.active) state.error = "";
  if (msg.active && msg.session && state.followLive && devKey(msg.session.device) !== devKey(state.viewDevice)) {
    viewDevice(msg.session.device);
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
  const stick = !options || options.stick !== false;
  const anchorId = options && Number.isFinite(options.anchorId) ? options.anchorId : null;
  const parts = [];
  for (const chunk of state.chunks) {
    if (chunk.id <= state.clearedBefore) continue;
    if (!state.showTx && chunk.dir === "tx") continue;
    parts.push(chunk.bytes);
  }
  const includedMax = parts.length ? state.chunks[state.chunks.length - 1].id : 0;
  let prefixLines = [];
  let restLines = state.historyLines;
  if (anchorId != null) {
    prefixLines = state.historyLines.filter((line) => line.id < anchorId);
    restLines = state.historyLines.filter((line) => line.id >= anchorId);
  }
  state.rendering = true;
  term.reset();
  const finish = (anchorRow) => {
    const extra = [];
    for (const chunk of state.chunks) {
      if (chunk.id <= includedMax || chunk.id <= state.clearedBefore) continue;
      if (!state.showTx && chunk.dir === "tx") continue;
      extra.push(chunk.bytes);
    }
    const place = () => {
      state.renderedChunkId = state.chunks.reduce((max, chunk) => Math.max(max, chunk.id), 0);
      state.rendering = false;
      if (anchorRow != null) term.scrollToLine(anchorRow);
      else if (stick) term.scrollToBottom();
    };
    if (extra.length) term.write(concat(extra), place);
    else place();
  };
  const live = concat(parts);
  const writeRest = (anchorRow) => {
    const history = historyText(restLines, true);
    const afterHistory = () => {
      if (live.length) term.write(live, () => finish(anchorRow));
      else finish(anchorRow);
    };
    if (history) term.write(history, afterHistory);
    else afterHistory();
  };
  const prefix = historyText(prefixLines, false);
  if (prefix) {
    term.write(prefix, () => {
      const buffer = term.buffer.active;
      writeRest(buffer.baseY + buffer.cursorY);
    });
  } else {
    writeRest(anchorId != null ? 0 : null);
  }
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
  state.viewDevice = path;
  state.historyLines = [];
  state.historyHasMore = false;
  state.chunks = [];
  state.lines = [];
  state.showMarker = false;
  state.liveSessionId = null;
  state.viewedId = null;
  state.followLive = devKey(path) === devKey(state.activeSession && state.activeSession.device);
  term.reset();
  send({ t: "subscribe_device", device: path, max_bytes: TAIL });
}

const HISTORY_PAGE = 200;
let toastTimer = 0;

function showToast(message) {
  toastEl.textContent = message;
  toastEl.classList.remove("hidden");
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => toastEl.classList.add("hidden"), 1600);
}

function requestOlderHistory() {
  if (state.loadingHistory || state.rendering) return;
  if (!state.viewDevice || !state.historyHasMore || !state.historyLines.length) {
    showToast("没有更多历史数据");
    return;
  }
  loadOlderHistory();
}

async function loadOlderHistory() {
  if (state.loadingHistory || !state.historyHasMore || !state.viewDevice || !state.historyLines.length) return;
  const anchorId = state.historyLines[0].id;
  const device = state.viewDevice;
  state.loadingHistory = true;
  try {
    // 多取一行，把当前最老的那行也带回来，对上以后再丢掉。
    const query = new URLSearchParams({
      device,
      before_id: String(anchorId + 1),
      limit: String(HISTORY_PAGE + 1),
    });
    if (state.liveSessionId) query.set("exclude_session", String(state.liveSessionId));
    const res = await fetch("/api/lines?" + query.toString());
    const body = await res.json();
    if (state.viewDevice !== device || !state.historyLines.some((line) => line.id === anchorId)) return;
    const seen = new Set(state.historyLines.map((line) => line.id));
    const fresh = [];
    for (const line of body.lines || []) {
      if (!line || line.id >= anchorId || seen.has(line.id)) continue;
      seen.add(line.id);
      fresh.push(line);
    }
    fresh.sort((a, b) => a.id - b.id);
    const trimmed = fresh.length > HISTORY_PAGE;
    if (trimmed) fresh.splice(0, fresh.length - HISTORY_PAGE);
    if (!fresh.length) {
      state.historyHasMore = false;
      showToast("没有更多历史数据");
      return;
    }
    const byId = new Map(state.historyLines.map((line) => [line.id, line]));
    for (const line of fresh) byId.set(line.id, line);
    state.historyLines = [...byId.values()].sort((a, b) => a.id - b.id);
    state.historyHasMore = !!body.has_more || trimmed;
    if (state.mode === "terminal") renderTerminal({ stick: false, anchorId });
    if (state.mode === "log") renderLog({ anchorId });
  } catch (err) {
    setError(String(err));
  } finally {
    state.loadingHistory = false;
  }
}

function devKey(path) {
  if (!path) return "";
  const parts = String(path).split("/").filter(Boolean);
  return parts[parts.length - 1] || "";
}

function renderLog(options) {
  const anchorId = options && Number.isFinite(options.anchorId) ? options.anchorId : null;
  const stick = anchorId == null && nearBottom(logEl);
  const format = (line) => {
    const dir = (line.dir === "tx" ? "TX" : "RX") + (line.broken ? "*" : "");
    return `${fmtNs(line.start_wall_ns)}  ${dir}  #${line.start_chunk_id}:${line.start_off}..#${line.end_chunk_id}:${line.end_off}  ${line.text}`;
  };
  const history = state.historyLines.map(format);
  const parts = history.slice();
  if (state.showMarker) parts.push("—— 以上是历史数据 ——");
  parts.push(...state.lines.map(format));
  logEl.textContent = parts.join("\n");
  if (anchorId != null) {
    const index = state.historyLines.findIndex((line) => line.id === anchorId);
    const height = logEl.scrollHeight / Math.max(parts.length, 1);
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
  const has = state.mode === "log" ? state.lines.length : state.chunks.length;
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
  note.textContent = state.error || (state.truncated ? "画面只保留最近一段，完整字节和时间在数据库里。" : "");
  const sendOk = liveHere && state.connected;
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
    state.followLive = true;
    viewDevice(body.session.device);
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
  const match = ports.find((port) => port.path === wanted || wanted.endsWith("/" + port.name));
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
    const want = state.followLive ? "latest" : String(state.viewedId || "");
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
  const want = state.followLive ? "latest" : String(state.viewedId || "latest");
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

function fitSoon() {
  requestAnimationFrame(() => {
    if (state.mode !== "terminal") return;
    try { fit.fit(); } catch (err) { /* 容器还没尺寸时忽略 */ }
  });
}

function trimChunks() {
  let total = 0;
  for (const chunk of state.chunks) total += chunk.bytes.length;
  while (total > TAIL * 4 && state.chunks.length > 1) {
    const dropped = state.chunks.shift();
    total -= dropped.bytes.length;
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

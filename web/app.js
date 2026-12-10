const TAIL = 262144;
const PREF = "uart-daemon-prefs-v1";

const deviceSel = document.getElementById("device");
let preferredDevice = "";
let lastPortKey = "";
const baudInput = document.getElementById("baud");
const bitsSel = document.getElementById("bits");
const paritySel = document.getElementById("parity");
const stopSel = document.getElementById("stop");
const flowSel = document.getElementById("flow");
const dtrBox = document.getElementById("dtr");
const rtsBox = document.getElementById("rts");
const sessionSel = document.getElementById("session");
const openBtn = document.getElementById("open");
const closeBtn = document.getElementById("close");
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
const termEl = document.getElementById("term");
const logEl = document.getElementById("log-view");
const hexEl = document.getElementById("hex-view");

const state = {
  socket: null,
  socketGen: 0,
  connected: false,
  booted: false,
  followLive: true,
  viewedId: null,
  viewed: null,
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
openBtn.addEventListener("click", openPort);
closeBtn.addEventListener("click", closePort);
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
for (const el of [deviceSel, baudInput, bitsSel, paritySel, stopSel, flowSel, dtrBox, rtsBox, eolSel]) {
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
  state.booted = true;
  state.viewed = msg.session || null;
  state.viewedId = msg.session ? msg.session.id : null;
  state.chunks = (msg.chunks || []).map(decodeChunk);
  state.lines = msg.lines || [];
  state.lastChunkId = state.chunks.reduce((max, chunk) => Math.max(max, chunk.id), 0);
  state.lastLineId = state.lines.reduce((max, line) => Math.max(max, line.id), 0);
  state.baseOffset = Number(msg.base_offset || 0);
  state.truncated = !!msg.truncated;
  state.clearedBefore = 0;
  if (msg.active_session_id && msg.session && msg.active_session_id === msg.session.id) {
    state.active = true;
    state.activeSession = msg.session;
  }
  paint(true);
  renderStatus();
  syncSessionSelect();
}

function appendChunk(msg) {
  if (!state.viewedId || msg.session_id !== state.viewedId) return;
  if (msg.id <= state.lastChunkId) return;
  const chunk = decodeChunk(msg);
  state.chunks.push(chunk);
  state.lastChunkId = chunk.id;
  trimChunks();
  if (state.mode === "terminal" && chunk.id > state.clearedBefore && (state.showTx || chunk.dir === "rx")) {
    term.write(chunk.bytes);
  }
  if (state.mode === "hex") renderHex();
  updateEmpty();
  renderStatus();
}

function appendLines(msg) {
  if (!state.viewedId || msg.session_id !== state.viewedId) return;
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
  if (msg.active && msg.session && state.followLive && msg.session.id !== state.viewedId) {
    state.viewedId = msg.session.id;
    send({ t: "subscribe", session_id: msg.session.id, max_bytes: TAIL });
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

function renderTerminal() {
  const parts = [];
  for (const chunk of state.chunks) {
    if (chunk.id <= state.clearedBefore) continue;
    if (!state.showTx && chunk.dir === "tx") continue;
    parts.push(chunk.bytes);
  }
  term.reset();
  const bytes = concat(parts);
  if (bytes.length) term.write(bytes, () => term.scrollToBottom());
}

function renderLog() {
  const stick = nearBottom(logEl);
  const lines = state.lines.map((line) => {
    const dir = (line.dir === "tx" ? "TX" : "RX") + (line.broken ? "*" : "");
    return `${fmtNs(line.start_wall_ns)}  ${dir}  #${line.start_chunk_id}:${line.start_off}..#${line.end_chunk_id}:${line.end_off}  ${line.text}`;
  });
  logEl.textContent = lines.join("\n");
  if (stick) logEl.scrollTop = logEl.scrollHeight;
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
  closeBtn.disabled = !state.active;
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
    state.viewedId = body.session.id;
    send({ t: "subscribe", session_id: body.session.id, max_bytes: TAIL });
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

function setError(message) {
  const text = String(message);
  state.error = text.includes("Failed to fetch") ? "连不上 daemon" : text;
  renderStatus();
}

function setBusy(busy) {
  openBtn.disabled = busy;
  closeBtn.disabled = busy || !state.active;
}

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

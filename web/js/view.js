function paint(rebuildTerminal) {
  if (state.mode === "terminal" && rebuildTerminal) renderTerminal();
  if (state.mode === "log") renderLog();
  if (state.mode === "hex") renderHex();
  updateEmpty();
}

function renderTerminal(options) {
  const gen = ++state.renderGen;
  const cleared = state.clearedBefore !== null && !state.pageMode;
  const history = state.pageMode ? state.historyLines : state.truncated || cleared ? [] : state.historyLines;
  const chunks = state.pageMode ? [] : state.chunks.filter(c => c.id > (state.clearedBefore ?? 0) && (state.showTx || c.dir === "rx"));
  const lineAnchor = options?.anchorId;
  const chunkAnchor = options?.chunkAnchor;
  const split = lineAnchor == null ? (chunkAnchor == null ? 0 : history.length) :
    history.filter(line => line.id < lineAnchor).length;
  const prefix = historyText(history.slice(0, split), false);
  const suffix = historyText(history.slice(split), !state.pageMode && !state.truncated && !cleared);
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
    else if (options?.anchorId != null || options?.chunkAnchor != null) term.scrollToLine(anchorRow);
    else if (state.pageMode && options?.scroll === "end") term.scrollToBottom();
    else if (state.pageMode) term.scrollToTop();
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
  if (state.pageMode) {
    logEl.scrollTop = options?.scroll === "end" ? logEl.scrollHeight : 0;
  } else if (anchorId != null) {
    let index = state.lines.findIndex((line) => line.id === anchorId);
    if (state.showMarker && marker <= index) index++;
    const height = parseFloat(getComputedStyle(logEl).lineHeight);
    logEl.scrollTop = Math.max(0, index) * height;
  } else if (stick) {
    logEl.scrollTop = logEl.scrollHeight;
  }
}

function renderHex(options) {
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
  if (state.pageMode) hexEl.scrollTop = options?.scroll === "end" ? hexEl.scrollHeight : 0;
  else if (stick) hexEl.scrollTop = hexEl.scrollHeight;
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
  const deviceView = state.target.t === "subscribe_device";
  const selected = selectedSession();
  const viewing = !deviceView || sessionMatches(state.viewed, deviceSel.value) ? state.viewed : null;
  const live = deviceView ? selected : activeSessionById(viewing?.id);
  const activeCount = state.activeSessions.length;
  dot.className = "dot" + (state.error && !live ? " err" : live ? " on" : "");
  if (!state.connected) statusText.textContent = "与 daemon 断开，正在重连…";
  else if (!state.booted) statusText.textContent = "正在载入…";
  else if (live) {
    statusText.textContent = `记录中 · ${live.device} @ ${live.baud} ${live.frame} · 会话 #${live.id}` +
      (activeCount > 1 ? ` · 共 ${activeCount} 路采集中` : "");
  } else if (deviceView && deviceSel.value) {
    statusText.textContent = `${deviceSel.value} 未打开` +
      (viewing ? ` · 历史会话 #${viewing.id} · 只读` : "") +
      (activeCount > 0 ? ` · 另有 ${activeCount} 路采集中` : "");
  } else if (viewing) {
    statusText.textContent = `历史会话 #${viewing.id} · ${viewing.device} @ ${viewing.baud} ${viewing.frame} · 只读` +
      (selected ? ` · 该串口当前采集中 (#${selected.id})` : "");
  } else statusText.textContent = "还没有记录";

  const rx = (live || viewing)?.rx_bytes || 0;
  const tx = (live || viewing)?.tx_bytes || 0;
  const last = live?.last_rx_wall_ns;
  counters.textContent = `RX ${fmtBytes(rx)} · TX ${fmtBytes(tx)}` + (last ? ` · 最近接收 ${fmtNs(last)}` : "");
  note.textContent = state.error || (state.pageMode ? "正在按页查看历史，采集仍在继续。点「最新」恢复实时显示。" : state.paused ? "已固定历史窗口，采集仍在继续。点「返回最新」恢复实时显示。" : state.truncated ? "正在显示最近一段，可上翻或用翻页器查看更早记录。" : "");
  document.getElementById("latest-window").hidden = !state.pinned && !state.pageMode;
  syncPager();
  const sendOk = canSend();
  lineInput.disabled = !sendOk;
  sendBtn.disabled = !sendOk;
  // History pages are a closed xterm buffer; typing must not land on that page's last line.
  term.options.scrollOnUserInput = !state.pageMode && !state.paused;
  downloadBtn.disabled = state.awaitingBacklog || !state.viewedId;
  syncPortButton();
  renderActivePorts();
}

function canSend() {
  return !!(
    state.connected &&
    state.liveSessionId &&
    state.liveSessionId === selectedSession()?.id
  );
}

function applyMode() {
  document.querySelectorAll(".modes button").forEach((button) => {
    button.classList.toggle("on", button.dataset.mode === state.mode);
  });
  termEl.classList.toggle("hidden", state.mode !== "terminal");
  logEl.classList.toggle("hidden", state.mode !== "log");
  hexEl.classList.toggle("hidden", state.mode !== "hex");
  const hex = state.mode === "hex";
  pageSizeField.classList.toggle("hidden", hex);
  pageJumpField.classList.toggle("hidden", hex);
  pageGoBtn.classList.toggle("hidden", hex);
  pageBackBtn.textContent = hex ? "往前 10 段" : "往前 10 页";
  pageFwdBtn.textContent = hex ? "往后 10 段" : "往后 10 页";
}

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

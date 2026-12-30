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
    if (gen > 1) refreshPorts();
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

function sameTarget(a, b) {
  return !!a && !!b && a.t === b.t && a.session_id === b.session_id && a.device === b.device;
}

function subscribe(target) {
  const keepLive = sameTarget(state.target, target);
  state.target = target;
  state.awaitingBacklog = true;
  state.generation++;
  // Same-target reloads (回到最新) must keep sending; a target switch must not write the old session.
  if (!keepLive) state.liveSessionId = null;
  state.loadingHistory = false;
  state.pageMode = false;
  send({ ...target, request_id: ++state.requestId, max_bytes: TAIL });
  syncSessionSelect();
  renderStatus();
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
  if (Array.isArray(msg.active_sessions)) {
    ++statusRequest;
    state.activeSessions = msg.active_sessions;
  } else if (msg.session && msg.active_session_id && msg.active_session_id === msg.session.id) {
    upsertActiveSession(msg.session);
  } else if (msg.device && !msg.active_session_id && state.target.t !== "subscribe") {
    removeActiveDevice(msg.device);
  } else if (msg.session && msg.active_session_id !== msg.session.id) {
    removeActiveSession(msg.session);
  }
  if (state.target.t !== "subscribe_device") {
    const port = viewedPort();
    if (port) deviceSel.value = preferredDevice = port.path;
  }
  syncPortFrame();
  paint(true);
  renderStatus();
  syncSessionSelect();
  restoreWindow(gen, oldFloor, oldChunkFloor, historyFloor, historyBudget);
  refreshPager();
}

function appendChunk(msg) {
  if (!state.liveSessionId || msg.session_id !== state.liveSessionId) return;
  if (msg.id <= state.lastChunkId) return;
  if (state.paused || state.pageMode) return;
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
  if (state.paused || state.pageMode) return;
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
  ++statusRequest;
  if (msg.active && msg.session) upsertActiveSession(msg.session);
  else removeActiveSession(msg.session);
  if (msg.session?.id === state.viewedId) state.viewed = msg.session;
  if (msg.error && sessionMatches(msg.session, deviceSel.value)) state.error = msg.error;
  else if (msg.active && sessionMatches(msg.session, deviceSel.value)) state.error = "";
  if (msg.active) followSession(msg.session);
  else if (msg.session && msg.session.id === state.liveSessionId) state.liveSessionId = null;
  syncPortFrame();
  renderStatus();
  refreshPorts();
  refreshSessions();
  if (!portBusy) poll();
}

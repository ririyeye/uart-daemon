function requestOlderHistory() {
  if (state.pageMode) {
    if (state.loadingHistory || (state.mode === "terminal" && state.rendering)) return;
    goPage("prev", undefined, { scroll: "end" });
    return;
  }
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

function requestNewerHistory() {
  if (!state.pageMode || state.loadingHistory || (state.mode === "terminal" && state.rendering)) return;
  goPage("next");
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
    if (gen === state.generation) {
      state.loadingHistory = false;
      syncPager();
    }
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

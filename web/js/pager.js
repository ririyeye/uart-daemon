let toastTimer = 0;

function showToast(message) {
  toastEl.textContent = message;
  toastEl.classList.remove("hidden");
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => toastEl.classList.add("hidden"), 1600);
}

function currentPageSize() {
  return Math.min(5000, Math.max(1, Number(state.pageSize) || HISTORY_PAGE));
}

function lineScopeQuery() {
  const query = new URLSearchParams();
  if (state.target.t === "subscribe" && state.viewedId) query.set("session_id", String(state.viewedId));
  else if (state.viewDevice) query.set("device", state.viewDevice);
  else if (state.viewedId) query.set("session_id", String(state.viewedId));
  return query;
}

function visibleLineBounds() {
  const rows = state.mode === "log" && !state.pageMode ? state.lines :
    state.pageMode ? state.historyLines.length ? state.historyLines : state.lines :
    state.historyLines.length ? state.historyLines : state.lines;
  return { first: rows[0], last: rows.at(-1), count: rows.length };
}

function visibleChunkBounds() {
  return { first: state.chunks[0], last: state.chunks.at(-1) };
}

async function fetchJson(url) {
  const res = await fetch(url);
  const body = await res.json();
  if (!res.ok || body.ok === false) throw new Error(body.error || `读取历史失败：HTTP ${res.status}`);
  return body;
}

function applyLinePage(body, view) {
  const lines = body.lines || [];
  state.pageMode = true;
  state.pinned = true;
  state.paused = true;
  state.pageHasOlder = !!body.has_older;
  state.pageHasNewer = !!body.has_newer;
  state.pageTotal = Number(body.total) || 0;
  state.pageOlder = Number(body.older) || 0;
  state.historyLines = lines;
  state.lines = lines;
  state.historyHasMore = state.pageHasOlder;
  state.logHasMore = state.pageHasOlder;
  state.chunks = [];
  state.truncated = false;
  state.showMarker = false;
  if (state.mode === "terminal") renderTerminal(view);
  if (state.mode === "log") renderLog(view);
  updateEmpty();
  renderStatus();
}

function applyChunkPage(body, view) {
  const chunks = (body.chunks || []).map(decodeChunk);
  state.pageMode = true;
  state.pinned = true;
  state.paused = true;
  state.pageHasOlder = !!body.truncated;
  state.pageHasNewer = !!body.has_newer;
  state.chunks = chunks;
  state.chunkBytes = chunks.reduce((sum, chunk) => sum + chunk.bytes.length, 0);
  state.baseOffset = Number(body.base_offset || 0);
  state.truncated = !!body.truncated;
  state.historyLines = [];
  renderHex(view);
  updateEmpty();
  renderStatus();
}

async function refreshPager() {
  if (!state.booted || state.pageMode || state.awaitingBacklog) {
    syncPager();
    return;
  }
  const gen = state.generation;
  try {
    if (state.mode === "hex") {
      state.pageHasOlder = !!state.truncated;
      state.pageHasNewer = false;
      state.pageTotal = 0;
      state.pageOlder = 0;
    } else {
      const query = lineScopeQuery();
      if (![...query.keys()].length) {
        syncPager();
        return;
      }
      const first = visibleLineBounds().first;
      query.set("limit", "1");
      query.set("total", "true");
      if (first) query.set("after_id", String(Math.max(0, first.id - 1)));
      else query.set("from", "oldest");
      const body = await fetchJson(`/api/lines?${query}`);
      if (gen !== state.generation || state.pageMode) return;
      state.pageTotal = Number(body.total) || 0;
      state.pageOlder = Number(body.older) || 0;
      state.pageHasOlder = !!body.has_older || state.pageOlder > 0;
      state.pageHasNewer = false;
    }
  } catch (err) {
    /* 翻页器计数失败时仍保留按钮 */
  }
  syncPager();
}

function syncPager() {
  const ready = state.booted && !state.awaitingBacklog && !state.loadingHistory;
  const hex = state.mode === "hex";
  const canPage = ready && (hex ? !!state.viewedId : !!(state.viewDevice || state.viewedId));
  pageFirstBtn.disabled = !canPage || (state.pageMode && !state.pageHasOlder);
  pagePrevBtn.disabled = !canPage || (state.pageMode ? !state.pageHasOlder : !state.pageHasOlder && !state.truncated && !state.logHasMore && !state.historyHasMore);
  pageBackBtn.disabled = pagePrevBtn.disabled;
  pageNextBtn.disabled = !canPage || !state.pageMode || !state.pageHasNewer;
  pageFwdBtn.disabled = pageNextBtn.disabled;
  pageLastBtn.disabled = !ready || (!state.pageMode && !state.pinned);
  pageGoBtn.disabled = !canPage || hex;
  pageSizeSel.disabled = !canPage || hex;
  pageJumpInput.disabled = !canPage || hex;
  if (!state.booted) {
    pageInfo.textContent = "正在载入…";
    return;
  }
  if (hex) {
    const { first, last } = visibleChunkBounds();
    if (!first) pageInfo.textContent = "这一段没有 Hex 记录";
    else if (state.pageMode) {
      pageInfo.textContent = `历史段 · chunk #${first.id}–#${last.id} · 偏移 ${state.baseOffset}`;
    } else {
      pageInfo.textContent = `最新段 · chunk #${first.id}–#${last.id}` + (state.truncated ? " · 还有更早数据" : "");
    }
    return;
  }
  const size = currentPageSize();
  const total = state.pageTotal;
  const pages = Math.max(1, Math.ceil((total || 1) / size));
  const page = Math.min(pages, Math.floor(state.pageOlder / size) + 1);
  const bounds = visibleLineBounds();
  if (!bounds.first) {
    pageInfo.textContent = total ? `共 ${total} 行` : "还没有文本行";
    return;
  }
  const span = `${fmtNs(bounds.first.start_wall_ns)} – ${fmtNs(bounds.last.start_wall_ns)}`;
  if (state.pageMode) pageInfo.textContent = `第 ${page} / ${pages} 页 · 共 ${total} 行 · ${span}`;
  else pageInfo.textContent = `最新窗口 · 第 ${page}–${pages} 页 · 共 ${total} 行 · ${span}`;
}

function resumeLiveView() {
  if (!state.booted || state.awaitingBacklog) return;
  if (!state.pageMode && !state.paused) return;
  state.scope = "";
  subscribe(state.target);
}

async function goPage(action, page, view) {
  if (state.awaitingBacklog || state.loadingHistory) return;
  if (action === "last") {
    state.scope = "";
    subscribe(state.target);
    return;
  }
  const gen = state.generation;
  state.loadingHistory = true;
  syncPager();
  try {
    if (state.mode === "hex") await goChunkPage(action, gen, view);
    else await goLinePage(action, gen, page, view);
  } catch (err) {
    if (gen === state.generation) showToast(`${err}，可再点一次翻页`);
  } finally {
    if (gen === state.generation) state.loadingHistory = false;
    syncPager();
  }
}

async function goLinePage(action, gen, page, view) {
  const size = currentPageSize();
  const query = lineScopeQuery();
  if (![...query.keys()].length) return;
  query.set("limit", String(size));
  query.set("total", "true");
  const bounds = visibleLineBounds();
  if (action === "first") query.set("from", "oldest");
  else if (action === "jump") query.set("skip", String(Math.max(0, (page - 1) * size)));
  else if (action === "reload") {
    if (!state.pageHasOlder) query.set("from", "oldest");
    else query.set("skip", String(state.pageOlder));
  } else if (action === "prev" || action === "back") {
    if (!bounds.first) query.set("from", "oldest");
    else if (action === "prev") query.set("before_id", String(bounds.first.id));
    else query.set("skip", String(Math.max(0, state.pageOlder - size * 10)));
  } else if (action === "next" || action === "fwd") {
    if (!state.pageMode || !bounds.last) return;
    if (action === "next") query.set("after_id", String(bounds.last.id));
    else {
      const skip = state.pageOlder + Math.max(bounds.count, size) + size * 9;
      if (state.pageTotal && skip >= state.pageTotal) {
        state.scope = "";
        subscribe(state.target);
        return;
      }
      query.set("skip", String(skip));
    }
  } else return;
  const body = await fetchJson(`/api/lines?${query}`);
  if (gen !== state.generation) return;
  if (!body.lines?.length) {
    showToast(action === "next" || action === "fwd" ? "已经是最新一页" : "没有更多历史数据");
    return;
  }
  if ((action === "next" || action === "fwd") && !body.has_newer) {
    state.scope = "";
    subscribe(state.target);
    return;
  }
  applyLinePage(body, view);
}

async function goChunkPage(action, gen, view) {
  if (!state.viewedId) return;
  const query = new URLSearchParams({ session_id: String(state.viewedId), max_bytes: String(TAIL) });
  const { first, last } = visibleChunkBounds();
  if (action === "first" || (action === "reload" && !state.pageHasOlder)) query.set("from", "oldest");
  else if (action === "reload") {
    if (first) query.set("after_id", String(Math.max(0, first.id - 1)));
    else query.set("from", "oldest");
  } else if (action === "prev") {
    if (!first) return;
    query.set("before_id", String(first.id));
  } else if (action === "back") {
    await walkChunkPages("before", 10, gen);
    return;
  } else if (action === "next") {
    if (!last) return;
    query.set("after_id", String(last.id));
  } else if (action === "fwd") {
    await walkChunkPages("after", 10, gen);
    return;
  } else return;
  let body = await fetchJson(`/api/chunks?${query}`);
  if (gen !== state.generation) return;
  if (action === "prev" && body.chunks?.length && !body.truncated) {
    body = await fetchJson(`/api/chunks?session_id=${state.viewedId}&from=oldest&max_bytes=${TAIL}`);
    if (gen !== state.generation) return;
  }
  if (!body.chunks?.length) {
    showToast("没有更多历史数据");
    return;
  }
  if ((action === "next" || action === "fwd") && !body.has_newer) {
    state.scope = "";
    subscribe(state.target);
    return;
  }
  applyChunkPage(body, view);
}

async function walkChunkPages(direction, steps, gen) {
  let first = state.chunks[0]?.id;
  let last = state.chunks.at(-1)?.id;
  let body = null;
  for (let i = 0; i < steps; i++) {
    const query = new URLSearchParams({ session_id: String(state.viewedId), max_bytes: String(TAIL) });
    if (direction === "before") {
      if (!first) break;
      query.set("before_id", String(first));
    } else {
      if (!last) break;
      query.set("after_id", String(last));
    }
    body = await fetchJson(`/api/chunks?${query}`);
    if (gen !== state.generation) return;
    if (!body.chunks?.length) break;
    first = body.chunks[0].id;
    last = body.chunks.at(-1).id;
    if (direction === "before" && !body.truncated) break;
    if (direction === "after" && !body.has_newer) {
      state.scope = "";
      subscribe(state.target);
      return;
    }
  }
  if (direction === "before" && body && !body.truncated) {
    body = await fetchJson(`/api/chunks?session_id=${state.viewedId}&from=oldest&max_bytes=${TAIL}`);
    if (gen !== state.generation) return;
  }
  if (body?.chunks?.length) applyChunkPage(body);
  else showToast("没有更多历史数据");
}

function jumpToPage() {
  const pages = Math.max(1, Math.ceil((state.pageTotal || 1) / currentPageSize()));
  const page = Number(pageJumpInput.value);
  if (!Number.isInteger(page) || page < 1 || page > pages) {
    showToast(`请输入 1 到 ${pages} 之间的页码`);
    return;
  }
  goPage("jump", page);
}

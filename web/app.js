termEl.addEventListener("wheel", (event) => {
  if (state.mode !== "terminal") return;
  if (event.deltaY < 0) {
    pinWindow();
    if (term.buffer.active.viewportY > 0) return;
    event.preventDefault();
    requestOlderHistory();
    return;
  }
  if (event.deltaY > 0 && state.pageMode &&
      term.buffer.active.viewportY >= term.buffer.active.baseY) {
    event.preventDefault();
    requestNewerHistory();
  }
}, { capture: true, passive: false });
logEl.addEventListener("wheel", (event) => {
  if (state.mode !== "log") return;
  if (event.deltaY < 0) {
    pinWindow();
    if (logEl.scrollTop > 0) return;
    event.preventDefault();
    requestOlderHistory();
    return;
  }
  if (event.deltaY > 0 && state.pageMode && nearBottom(logEl)) {
    event.preventDefault();
    requestNewerHistory();
  }
}, { capture: true, passive: false });
hexEl.addEventListener("wheel", (event) => {
  if (state.mode !== "hex" || !state.pageMode) return;
  if (event.deltaY < 0 && hexEl.scrollTop <= 0) {
    event.preventDefault();
    goPage("prev", undefined, { scroll: "end" });
  } else if (event.deltaY > 0 && nearBottom(hexEl)) {
    event.preventDefault();
    goPage("next");
  }
}, { capture: true, passive: false });
term.onData((data) => {
  if (!canSend() || !data) return;
  send({ t: "write_text", text: data, session_id: state.liveSessionId });
  resumeLiveView();
});
term.onBinary((data) => {
  if (!canSend() || !data) return;
  const bytes = new Uint8Array(data.length);
  for (let i = 0; i < data.length; i++) bytes[i] = data.charCodeAt(i) & 0xff;
  send({ t: "write_b64", b64: b64FromBytes(bytes), session_id: state.liveSessionId });
  resumeLiveView();
});

document.querySelectorAll(".modes button").forEach((button) => {
  button.addEventListener("click", () => {
    state.mode = button.dataset.mode;
    savePrefs();
    applyMode();
    if (state.pageMode) goPage("reload");
    else paint(true);
    refreshPager();
  });
});

refreshBtn.addEventListener("click", refreshPorts);
portBtn.addEventListener("click", () => {
  const session = selectedSession();
  if (session) closePort(session.id);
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
pageFirstBtn.addEventListener("click", () => goPage("first"));
pageBackBtn.addEventListener("click", () => goPage("back"));
pagePrevBtn.addEventListener("click", () => goPage("prev"));
pageNextBtn.addEventListener("click", () => goPage("next"));
pageFwdBtn.addEventListener("click", () => goPage("fwd"));
pageLastBtn.addEventListener("click", () => goPage("last"));
pageGoBtn.addEventListener("click", jumpToPage);
pageJumpInput.addEventListener("keydown", (event) => {
  if (event.key === "Enter") {
    event.preventDefault();
    jumpToPage();
  }
});
pageSizeSel.addEventListener("change", () => {
  state.pageSize = Number(pageSizeSel.value) || HISTORY_PAGE;
  savePrefs();
  if (state.pageMode) goPage("reload");
  else refreshPager();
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
    if (deviceSel.value) subscribe({ t: "subscribe_device", device: deviceSel.value });
    else subscribe({ t: "subscribe_latest" });
  } else {
    subscribe({ t: "subscribe", session_id: Number(sessionSel.value) });
  }
});
deviceSel.addEventListener("change", () => {
  preferredDevice = deviceSel.value;
  state.error = "";
  syncPortFrame();
  savePrefs();
  viewDevice(deviceSel.value);
  poll();
});
for (const el of [baudInput, bitsSel, paritySel, stopSel, flowSel, dtrBox, rtsBox, eolSel]) {
  el.addEventListener("change", savePrefs);
}

setupBaudMenu();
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

syncPortButton();

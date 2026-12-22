function loadPrefs() {
  let prefs = {};
  try { prefs = JSON.parse(localStorage.getItem(PREF) || "{}"); } catch (err) { prefs = {}; }
  if (prefs.device && !prefs.device.includes("/by-id/")) {
    preferredDevice = comName(prefs.device) || prefs.device;
    draftFrames.set(preferredDevice, prefsFrame(prefs));
  }
  if (prefs.eol) eolSel.value = prefs.eol;
  if (prefs.mode) state.mode = prefs.mode;
  if (prefs.pageSize) state.pageSize = Number(prefs.pageSize) || HISTORY_PAGE;
  pageSizeSel.value = String(state.pageSize);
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
    pageSize: state.pageSize,
  };
  if (prefs.device) draftFrames.set(prefs.device, prefsFrame(prefs));
  localStorage.setItem(PREF, JSON.stringify(prefs));
}

function prefsFrame(prefs) {
  return { baud: prefs.baud, data_bits: prefs.bits, parity: prefs.parity,
    stop_bits: prefs.stop, flow: prefs.flow, dtr: prefs.dtr, rts: prefs.rts };
}

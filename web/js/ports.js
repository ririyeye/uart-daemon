function viewDevice(path) {
  if (!path) return;
  subscribe({ t: "subscribe_device", device: path });
}

function samePort(a, b) {
  return !!a && !!b && (a === b || (comName(a) !== "" && comName(a) === comName(b)));
}

function sessionMatches(session, path) {
  return session && (samePort(session.device, path) || samePort(session.device_path, path));
}

function selectedSession() {
  return sessionMatches(state.activeSession, deviceSel.value) ? state.activeSession : null;
}

function followSession(session) {
  if (state.connected && session && session.id !== state.liveSessionId &&
      (state.target.t === "subscribe_latest" ||
       (state.target.t === "subscribe_device" && sessionMatches(session, state.target.device)))) {
    subscribe(state.target);
  }
}

function viewedPort() {
  return knownPorts.find(p => samePort(p.path, state.viewDevice) || sessionMatches(state.viewed, p.path));
}

function comName(path) {
  const match = /^(?:\\\\\.\\)?(COM[0-9]+)$/i.exec(path);
  return match ? match[1].toUpperCase() : "";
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
    if (device !== deviceSel.value) return;
    if (!res.ok || body.ok === false) {
      setError(body.error || "打开失败");
      return;
    }
    state.error = "";
    subscribe({ t: "subscribe_latest" });
    term.focus();
  } catch (err) {
    if (device === deviceSel.value) setError(String(err));
  } finally {
    refreshPorts();
    refreshSessions();
    await poll();
    setBusy(false);
  }
}

async function closePort(id) {
  setBusy(true);
  try {
    const res = await fetch(`/api/session?session_id=${id}`, { method: "DELETE" });
    const body = await res.json();
    if (!res.ok || body.ok === false) setError(body.error || "关闭失败");
  } catch (err) {
    setError(String(err));
  } finally {
    await poll();
    setBusy(false);
    refreshSessions();
  }
}

function sendLine() {
  if (!canSend()) return;
  const suffix = eolSel.value === "lf" ? "\n" : eolSel.value === "crlf" ? "\r\n" : "\r";
  send({ t: "write_text", text: lineInput.value + suffix, session_id: state.liveSessionId });
  lineInput.value = "";
}

async function refreshPorts() {
  const request = ++portsRequest;
  try {
    const res = await fetch("/api/ports");
    const body = await res.json();
    if (request !== portsRequest) return;
    if (!res.ok || !body.ok) throw Error(body.error || "扫描串口失败");
    fillPorts(body.ports);
  } catch (err) {
    if (request === portsRequest) setError(String(err));
  }
}

function fillPorts(ports) {
  knownPorts = ports;
  const key = ports.map((port) => `${port.path}|${port.label}`).join("\n");
  const wanted = state.target.t === "subscribe_device" ? state.target.device :
    viewedPort()?.path || deviceSel.value || preferredDevice;
  if (key !== lastPortKey || !ports.length) {
    lastPortKey = key;
    deviceSel.replaceChildren();
    if (!ports.length) deviceSel.add(new Option("没有串口", ""));
    for (const port of ports) deviceSel.add(new Option(port.label || port.name, port.path));
  }
  deviceSel.value = ports.find(p => samePort(p.path, wanted))?.path || ports[0]?.path || "";
  if (deviceSel.value) preferredDevice = deviceSel.value;
  if (deviceSel.value && state.target.t === "subscribe_device" && !samePort(deviceSel.value, wanted)) {
    viewDevice(deviceSel.value);
  }
  syncPortFrame();
  renderStatus();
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
  const request = ++statusRequest;
  try {
    const res = await fetch("/api/session");
    const body = await res.json();
    if (request !== statusRequest) return;
    if (!res.ok || !body.ok) throw Error(body.error || "读取串口状态失败");
    const previousId = state.activeSession?.id;
    state.activeSession = body.active ? body.session : null;
    if (previousId !== state.activeSession?.id) {
      followSession(state.activeSession);
      refreshPorts();
    }
    if (body.error && (state.target.t !== "subscribe_device" || state.viewedId === body.latest_id &&
        sessionMatches(state.viewed, deviceSel.value))) state.error = body.error;
    else if (body.active) state.error = "";
    syncPortFrame();
    renderStatus();
  } catch (err) {
    if (request === statusRequest) setError(String(err));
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

function syncSessionSelect() {
  const want = String(state.target.session_id || "latest");
  if ([...sessionSel.options].some((opt) => opt.value === want)) sessionSel.value = want;
}

function syncPortFrame() {
  const path = deviceSel.value;
  const live = selectedSession();
  const saved = knownPorts.find(p => p.path === path && p.baud != null);
  const recent = state.target.t !== "subscribe" && sessionMatches(state.viewed, path) ? state.viewed : null;
  const frame = live || saved || recent;
  // Only reapply when the device or its actual settings change. Polling must not
  // overwrite what the user is typing into the closed port's baud field.
  const key = JSON.stringify([path, live?.id, frame?.baud, frame?.data_bits,
    frame?.parity, frame?.stop_bits, frame?.flow, frame?.dtr, frame?.rts]);
  if (key === frameKey) return;
  frameKey = key;
  const f = frame || draftFrames.get(path) || {};
  baudInput.value = f.baud ?? 115200;
  bitsSel.value = String(f.data_bits ?? 8);
  paritySel.value = f.parity ?? "none";
  stopSel.value = String(f.stop_bits ?? 1);
  flowSel.value = f.flow ?? "none";
  dtrBox.checked = !!f.dtr;
  rtsBox.checked = !!f.rts;
  for (const el of [baudInput, bitsSel, paritySel, stopSel, flowSel, dtrBox, rtsBox]) {
    el.disabled = !!live || !path;
  }
}

function setError(message) {
  const text = String(message);
  state.error = text.includes("Failed to fetch") ? "连不上 daemon" : text;
  renderStatus();
}

function syncPortButton() {
  const running = !!selectedSession();
  portBtn.textContent = running ? "关闭" : "打开";
  portBtn.classList.toggle("primary", !running);
  portBtn.classList.toggle("stop", running);
  portBtn.disabled = portBusy || !state.connected || !deviceSel.value;
  portBtn.title = running ? "关闭所选串口，停止记录" : state.activeSession ?
    `打开所选串口并停止 ${state.activeSession.device} 的采集` : "按当前参数打开串口";
}

function setBusy(busy) {
  portBusy = busy;
  syncPortButton();
}


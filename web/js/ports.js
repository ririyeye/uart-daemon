const BAUD_RATES = [
  110, 300, 600, 1200, 2400, 4800, 9600, 14400, 19200, 28800, 38400, 57600,
  115200, 128000, 230400, 256000, 460800, 500000, 576000, 921600,
  1000000, 1152000, 1500000, 2000000, 2500000, 3000000, 3500000, 4000000,
];

function viewDevice(path) {
  if (!path) return;
  subscribe({ t: "subscribe_device", device: path });
}

function fillBaudMenu() {
  baudMenu.replaceChildren();
  for (const rate of BAUD_RATES) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.dataset.baud = String(rate);
    btn.textContent = String(rate);
    btn.setAttribute("role", "option");
    baudMenu.appendChild(btn);
  }
}

function markBaudMenu() {
  const current = baudInput.value.trim();
  for (const btn of baudMenu.querySelectorAll("button")) {
    btn.classList.toggle("current", btn.dataset.baud === current);
  }
}

function placeBaudMenu() {
  const rect = baudCombo.getBoundingClientRect();
  baudMenu.style.left = `${Math.round(rect.left)}px`;
  baudMenu.style.top = `${Math.round(rect.bottom + 4)}px`;
  baudMenu.style.minWidth = `${Math.round(rect.width)}px`;
}

function setBaudMenu(open) {
  const show = !!open && !baudInput.disabled;
  baudMenu.classList.toggle("hidden", !show);
  baudToggle.setAttribute("aria-expanded", show ? "true" : "false");
  if (!show) return;
  markBaudMenu();
  placeBaudMenu();
  baudMenu.querySelector("button.current")?.scrollIntoView({ block: "nearest" });
}

function setupBaudMenu() {
  fillBaudMenu();
  baudToggle.addEventListener("click", (event) => {
    event.preventDefault();
    setBaudMenu(baudMenu.classList.contains("hidden"));
    if (!baudInput.disabled) baudInput.focus();
  });
  baudInput.addEventListener("input", markBaudMenu);
  baudInput.addEventListener("keydown", (event) => {
    if (event.key === "Escape") setBaudMenu(false);
    if (event.key === "ArrowDown") {
      event.preventDefault();
      setBaudMenu(true);
    }
  });
  baudMenu.addEventListener("mousedown", (event) => event.preventDefault());
  baudMenu.addEventListener("click", (event) => {
    const btn = event.target.closest("button[data-baud]");
    if (!btn) return;
    baudInput.value = btn.dataset.baud;
    setBaudMenu(false);
    savePrefs();
    baudInput.focus();
  });
  document.addEventListener("click", (event) => {
    if (!event.target.closest("#baud-combo") && !event.target.closest("#baud-menu")) setBaudMenu(false);
  });
  window.addEventListener("resize", () => {
    if (!baudMenu.classList.contains("hidden")) placeBaudMenu();
  });
  document.querySelector(".controls")?.addEventListener("scroll", () => setBaudMenu(false), { passive: true });
}

function samePort(a, b) {
  return !!a && !!b && (a === b || (comName(a) !== "" && comName(a) === comName(b)));
}

function sessionMatches(session, path) {
  return session && (samePort(session.device, path) || samePort(session.device_path, path));
}

function activeSessionById(id) {
  return id == null ? null : state.activeSessions.find(s => s.id === id) || null;
}

function activeSessionForDevice(path) {
  return path ? state.activeSessions.find(s => sessionMatches(s, path)) || null : null;
}

function upsertActiveSession(session) {
  if (!session) return;
  state.activeSessions = state.activeSessions.filter(
    s => s.id !== session.id && !sessionMatches(s, session.device) && !sessionMatches(s, session.device_path)
  );
  state.activeSessions.push(session);
}

function removeActiveSession(session) {
  if (!session) {
    state.activeSessions = [];
    return;
  }
  state.activeSessions = state.activeSessions.filter(s => s.id !== session.id);
}

function removeActiveDevice(path) {
  if (!path) return;
  state.activeSessions = state.activeSessions.filter(s => !sessionMatches(s, path));
}

function activeSessionsKey(list) {
  return list.map(s => `${s.id}:${s.baud}:${s.frame}`).sort().join(",");
}

function selectedSession() {
  return activeSessionForDevice(deviceSel.value);
}

function followSession(session) {
  if (!state.connected || !session || session.id === state.liveSessionId) return;
  if (state.target.t === "subscribe_device" && sessionMatches(session, state.target.device)) {
    subscribe(state.target);
  } else if (state.target.t === "subscribe_latest" &&
             (!state.liveSessionId || sessionMatches(session, state.viewDevice))) {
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
  const baud = Number(baudInput.value.trim());
  if (!device) return setError("先选择串口");
  if (!Number.isInteger(baud) || baud < 1 || baud > 12_000_000) return setError("波特率无效");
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
    if (res.ok && body.ok !== false && body.session) {
      upsertActiveSession(body.session);
    }
    if (device !== deviceSel.value) return;
    if (!res.ok || body.ok === false) {
      setError(body.error || "打开失败");
      return;
    }
    state.error = "";
    subscribe({ t: "subscribe_device", device });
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
    else {
      removeActiveSession({ id });
      if (state.liveSessionId === id) state.liveSessionId = null;
      syncPortFrame();
      renderStatus();
    }
  } catch (err) {
    setError(String(err));
  } finally {
    await poll();
    refreshPorts();
    setBusy(false);
    refreshSessions();
  }
}

function sendLine() {
  if (!canSend()) return;
  const suffix = eolSel.value === "lf" ? "\n" : eolSel.value === "crlf" ? "\r\n" : "\r";
  send({ t: "write_text", text: lineInput.value + suffix, session_id: state.liveSessionId });
  lineInput.value = "";
  resumeLiveView();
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
    const prevKey = activeSessionsKey(state.activeSessions);
    const sessions = Array.isArray(body.sessions)
      ? body.sessions
      : (body.active && body.session ? [body.session] : []);
    state.activeSessions = sessions;
    if (state.liveSessionId && !activeSessionById(state.liveSessionId)) {
      state.liveSessionId = null;
    }
    const nextKey = activeSessionsKey(sessions);
    if (prevKey !== nextKey) {
      const candidate = activeSessionForDevice(deviceSel.value) || body.session || sessions.at(-1) || null;
      followSession(candidate);
      refreshPorts();
    }
    const selected = selectedSession();
    const devError = body.errors && deviceSel.value
      ? Object.entries(body.errors).find(([dev]) => samePort(dev, deviceSel.value))?.[1]
      : null;
    if (devError) state.error = devError;
    else if (body.error && !body.errors && (state.target.t !== "subscribe_device" || state.viewedId === body.latest_id &&
        sessionMatches(state.viewed, deviceSel.value))) state.error = body.error;
    else if (selected || state.error === "连不上 daemon") state.error = "";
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
  baudToggle.disabled = baudInput.disabled;
  if (baudInput.disabled) setBaudMenu(false);
}

function setError(message) {
  const text = String(message);
  state.error = text.includes("Failed to fetch") ? "连不上 daemon" : text;
  renderStatus();
}

function syncPortButton() {
  const running = !!selectedSession() ||
    (!state.booted && !!knownPorts.find(p => samePort(p.path, deviceSel.value) && p.active));
  portBtn.textContent = running ? "关闭" : "打开";
  portBtn.classList.toggle("primary", !running);
  portBtn.classList.toggle("stop", running);
  portBtn.disabled = portBusy || !state.connected || !deviceSel.value;
  portBtn.title = running ? "关闭所选串口，停止记录" : "按当前参数打开串口（不影响其他正在采集的串口）";
}

let activePortsKey = "";

function renderActivePorts() {
  if (!activePortsEl) return;
  const sessions = state.activeSessions;
  activePortsEl.hidden = sessions.length === 0;
  const currentPath = deviceSel.value || state.viewDevice;
  const key = sessions
    .map(s => `${s.id}:${s.device}:${s.baud}:${sessionMatches(s, currentPath) ? 1 : 0}`)
    .join("|");
  if (key === activePortsKey) return;
  activePortsKey = key;
  activePortsEl.replaceChildren();
  for (const s of sessions) {
    const btn = document.createElement("button");
    btn.type = "button";
    const activeView = sessionMatches(s, currentPath);
    btn.className = "port-chip" + (activeView ? " on" : "");
    const shortName = s.device.replace(/^\/dev\//, "");
    btn.title = `切换到 ${s.device}（会话 #${s.id} · ${s.baud} ${s.frame}）`;
    const dotEl = document.createElement("span");
    dotEl.className = "chip-dot";
    dotEl.setAttribute("aria-hidden", "true");
    btn.append(dotEl, document.createTextNode(shortName));
    btn.addEventListener("click", () => {
      const targetPath = knownPorts.find(p => sessionMatches(s, p.path))?.path || s.device_path || s.device;
      if (!samePort(deviceSel.value, targetPath)) {
        deviceSel.value = targetPath;
        preferredDevice = targetPath;
        state.error = "";
        syncPortFrame();
        savePrefs();
      }
      viewDevice(targetPath);
      poll();
    });
    activePortsEl.appendChild(btn);
  }
}

function setBusy(busy) {
  portBusy = busy;
  syncPortButton();
}


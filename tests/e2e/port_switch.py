# /// script
# dependencies = ["playwright>=1.48,<2"]
# ///
"""Hardware-free toolbar regression. Run: uv run tests/e2e/port_switch.py"""
import json
import os
from pathlib import Path
from urllib.parse import urlsplit

from playwright.sync_api import expect, sync_playwright

WEB = Path(__file__).resolve().parents[2] / "web"
ports = [{"path": p, "name": p, "label": p} for p in ("COM2", "COM10", "COM11")]
ports[1].update(baud=38400, data_bits=7, parity="even", stop_bits="2", flow="software",
                dtr=False, rts=True)
live_sessions = [
    dict(id=1, device=r"\\.\com2", device_path="COM2", baud=921600, data_bits=8,
         parity="none", stop_bits="1", flow="hardware", dtr=True, rts=False,
         frame="8N1", rx_bytes=19, tx_bytes=7),
]
next_id = 2
operations = []
writes = []
held = []
delay_device = None


def find_live(device):
    return next((s for s in live_sessions if s["device_path"] == device), None)


def route_request(route):
    global next_id
    url = urlsplit(route.request.url)
    if not url.path.startswith("/api/"):
        route.fulfill(path=WEB / (url.path.lstrip("/") or "index.html"))
        return
    body = {"ok": True}
    if url.path == "/api/session":
        if route.request.method == "POST":
            req = route.request.post_data_json
            operations.append(("open", req))
            live_sessions[:] = [s for s in live_sessions if s["device_path"] != req["device"]]
            opened = dict(req, device_path=req["device"], id=next_id, frame="7E2", rx_bytes=0, tx_bytes=0)
            next_id += 1
            live_sessions.append(opened)
            body["session"] = opened
        elif route.request.method == "DELETE":
            operations.append(("close", url.query))
            if url.query.startswith("session_id="):
                sid = int(url.query.split("=", 1)[1])
                live_sessions[:] = [s for s in live_sessions if s["id"] != sid]
            else:
                live_sessions.clear()
        latest = live_sessions[-1] if live_sessions else None
        body.update(active=bool(live_sessions), session=body.get("session", latest), sessions=list(live_sessions))
    elif url.path == "/api/ports":
        body["ports"] = [
            dict(p, label=f"{p['name']}  · 使用中" if find_live(p["path"]) else p["name"],
                 active=bool(find_live(p["path"])))
            for p in ports
        ]
    elif url.path == "/api/sessions":
        body["sessions"] = list(live_sessions)
    route.fulfill(json=body)


def socket(ws):
    def message(text):
        sub = json.loads(text)
        if sub["t"] in ("write_text", "write_b64"):
            writes.append(sub)
            return
        latest = live_sessions[-1] if live_sessions else None
        device = sub.get("device") or (latest or {}).get("device_path")
        session = find_live(device)
        reply = json.dumps(dict(t="backlog", request_id=sub["request_id"], device=device,
                                active_session_id=session and session["id"], session=session,
                                history_lines=[], chunks=[], lines=[], base_offset=0))
        if delay_device == device:
            held.append(lambda: ws.send(reply))
        else:
            ws.send(reply)
    ws.on_message(message)


with sync_playwright() as pw:
    chrome = os.getenv("CHROME")
    browser = pw.chromium.launch(**({"executable_path": chrome} if chrome else {"channel": "chrome"}))
    page = browser.new_page()
    errors = []
    page.on("pageerror", lambda exc: errors.append(str(exc)))
    page.route("http://uart.test/**", route_request)
    page.route_web_socket("**/ws", socket)
    page.goto("http://uart.test/")
    by_id = lambda name: page.locator("#" + name)
    device, button, baud, send = map(by_id, ("device", "port", "baud", "send"))
    expect(button).to_have_text("关闭")
    expect(baud).to_have_value("921600")
    expect(send).to_be_enabled()
    expect(by_id("counters")).to_have_text("RX 19 B · TX 7 B")
    delay_device = "COM10"
    device.select_option("COM10")
    expect(button).to_have_text("打开")
    expect(by_id("status-text")).to_contain_text("COM10 未打开")
    expect(send).to_be_disabled()
    expect(by_id("counters")).to_have_text("RX 0 B · TX 0 B")
    assert [by_id(k).input_value() for k in ("baud", "bits", "parity", "stop", "flow")] == [
        "38400", "7", "even", "2", "software"]
    expect(by_id("rts")).to_be_checked()
    expect(by_id("dtr")).not_to_be_checked()

    # Unknown port starts with defaults, and a poll/port refresh can't erase an in-progress edit.
    device.select_option("COM11")
    delay_device = None
    assert len(held) == 1
    held.pop()()
    expect(baud).to_have_value("115200")
    expect(by_id("rts")).not_to_be_checked()
    by_id("baud-toggle").click()
    menu = by_id("baud-menu")
    expect(menu).to_be_visible()
    expect(menu.locator("button[data-baud='1200']")).to_have_count(1)
    expect(menu.locator("button[data-baud='115200']")).to_have_count(1)
    expect(menu.locator("button[data-baud='4000000']")).to_have_count(1)
    baud.fill("74880")
    page.evaluate("Promise.all([poll(), refreshPorts()])")
    expect(baud).to_have_value("74880")
    device.select_option("COM2")
    expect(button).to_have_text("关闭")
    expect(baud).to_have_value("921600")
    expect(by_id("dtr")).to_be_checked()
    expect(send).to_be_enabled()
    assert not operations, operations

    # A different client reopens the same device with a new baud; the normal
    # status refresh must update the form without a device-selection change.
    live_sessions[0] = dict(live_sessions[0], id=3, baud=230400)
    page.evaluate("poll()")
    expect(baud).to_have_value("230400")

    # Opening COM10 must keep COM2 running concurrently.
    device.select_option("COM10")
    button.click()
    expect(button).to_have_text("关闭")
    expect(send).to_be_enabled()
    expect(by_id("status-text")).to_contain_text("共 2 路采集中")
    expect(page.locator("#active-ports .port-chip")).to_have_count(2)
    assert operations == [("open", dict(device="COM10", baud=38400, data_bits=7, parity="even",
                                        stop_bits="2", flow="software", dtr=False, rts=True))]
    by_id("line").fill("probe")
    send.click()
    page.locator(".xterm-helper-textarea").press("a")

    # Clicking the active-port chip for COM2 switches back and confirms COM2 is still live on session 3.
    page.locator("#active-ports .port-chip", has_text="COM2").click()
    expect(device).to_have_value("COM2")
    expect(button).to_have_text("关闭")
    expect(baud).to_have_value("230400")
    expect(send).to_be_enabled()
    by_id("line").fill("on-com2")
    send.click()

    # Closing COM10 only stops COM10; COM2 remains live.
    device.select_option("COM10")
    button.click()
    expect(button).to_have_text("打开")
    expect(send).to_be_disabled()
    expect(by_id("status-text")).to_contain_text("另有 1 路采集中")
    assert operations[-1] == ("close", "session_id=2")

    device.select_option("COM2")
    expect(button).to_have_text("关闭")
    expect(send).to_be_enabled()
    assert writes == [
        {"t": "write_text", "session_id": 2, "text": "probe\r"},
        {"t": "write_text", "session_id": 2, "text": "a"},
        {"t": "write_text", "session_id": 3, "text": "on-com2\r"},
    ], writes
    assert not errors, errors
    browser.close()
print("PASS: live, saved, multi-port concurrent open/switch/write and targeted close")

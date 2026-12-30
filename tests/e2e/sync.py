"""Linux PTY -> real daemon -> Chromium. Run after cargo build; CHROME may name a browser."""
import contextlib
import glob
import json
import os
from pathlib import Path
import pty
import re
import select
import shutil
import sqlite3
import subprocess
import tempfile
import threading
import time
from urllib.request import Request, urlopen

HERE = Path(__file__).resolve().parent


def wait(predicate, label):
    deadline = time.monotonic() + 15
    while not predicate():
        if time.monotonic() > deadline:
            raise TimeoutError(label)
        time.sleep(.015)


def seq(first, last):
    return list(range(first, last + 1))


def run():
    cached = glob.glob(os.path.expanduser("~/.cache/ms-playwright/chromium_headless_shell-*/chrome-headless-shell-linux64/chrome-headless-shell"))
    chrome = os.getenv("CHROME") or shutil.which("chromium") or next(iter(cached), None)
    if not chrome:
        raise SystemExit("Set CHROME to the path of Chromium or chrome-headless-shell")
    with contextlib.ExitStack() as stack:
        work = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        path = work / "test.db"
        daemon = stack.enter_context(subprocess.Popen(
            [HERE.parents[1] / "target/debug/uart-daemon", "--listen", "127.0.0.1:0", "--db", path],
            stdout=subprocess.PIPE, text=True))
        def stop_daemon():
            daemon.terminate()
            daemon.communicate(timeout=5)
        stack.callback(stop_daemon)
        for line in daemon.stdout:
            address = re.search(r"http://127\.0\.0\.1:\d+/", line)
            if address:
                break
        else:
            raise RuntimeError("daemon failed to start")
        url = address.group()
        db = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        stack.callback(db.close)
        ports = [pty.openpty(), pty.openpty()]
        for pair in ports:
            for fd in pair:
                stack.callback(os.close, fd)

        def session(method, dev=0):
            body = json.dumps({"device": os.ttyname(ports[dev][1]), "exclusive": False}).encode()
            req = Request(url + "api/session", method=method, headers={"content-type": "application/json"},
                          data=body if method == "POST" else None)
            with urlopen(req, timeout=5) as res:
                return json.load(res).get("session", {}).get("id")

        def write(first, last, dev=0, pad=0):
            key = "OTHER" if dev else "ROW"
            data = "".join(f"{key}{n:06}{'.' * pad}\r\n" for n in seq(first, last)).encode()
            while data:
                data = data[os.write(ports[dev][0], data):]

        def committed(n, dev=0):
            expected = f"{'OTHER' if dev else 'ROW'}{n:06}"
            wait(lambda: (db.execute("select text from lines order by id desc limit 1")
                          .fetchone() or ("",))[0].startswith(expected), expected)

        for dev, first, last in [(0, 1, 371), (1, 1, 27), (0, 372, 650)]:
            session("POST", dev)
            write(first, last, dev)
            committed(last, dev)
            session("DELETE")
        active = session("POST")
        write(651, 1850)
        committed(1850)

        browser = stack.enter_context(subprocess.Popen(
            ["node", HERE / "browser.cjs", chrome, work / "profile", url],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True))
        stack.callback(browser.stdin.close)

        def response():
            assert select.select([browser.stdout], [], [], 15)[0], "browser timeout"
            return browser.stdout.readline()

        assert response().strip() == "ready"

        def js(expr):
            browser.stdin.write(json.dumps(expr) + "\n")
            browser.stdin.flush()
            result = json.loads(response())
            assert "error" not in result, result
            return result["value"]

        def until(expr):
            wait(lambda: js(expr), expr)

        def mode(name):
            js(f'document.querySelector("[data-mode={name}]").click()')

        def logrows():
            text = js("logEl.textContent")
            assert "OTHER" not in text
            return [int(n) for n in re.findall(r"ROW(\d+)", text)]

        def termrows():
            return js(r"""Array.from({length:term.buffer.active.length},(_,i)=>
              term.buffer.active.getLine(i).translateToString(true)).join('\n')
              .match(/ROW\d+/g)?.map(s=>+s.slice(3)) || []""")

        def wheel():
            js("logEl.scrollTop=0;logEl.dispatchEvent(new WheelEvent('wheel',{deltaY:-90,cancelable:true}))")

        def page_all():
            while js("state.logHasMore"):
                wheel()
                until("!state.loadingHistory")

        def select_session(value):
            js(f"sessionSel.value='{value}';sessionSel.dispatchEvent(new Event('change'))")
            until("!state.awaitingBacklog && !state.loadingHistory")

        until("typeof state==='object' && state.booted && !state.rendering")
        # Resize the same live page: xterm initially has the fullscreen rows/cols.
        original_size = js("({width: innerWidth, height: innerHeight})")
        for view in ("terminal", "log", "hex"):
            mode(view)
            for width, height in ((1920, 1080), (1024, 480), (420, 320), (1366, 768)):
                js({"width": width, "height": height})
                js("new Promise(r => requestAnimationFrame(() => requestAnimationFrame(r)))")
                layout = js("""(() => {
                    const rect = s => document.querySelector(s).getBoundingClientRect();
                    const page = document.scrollingElement, stage = rect('#stage'), footer = rect('footer');
                    const panel = rect(state.mode === 'terminal' ? '.xterm-viewport' :
                        state.mode === 'log' ? '#log-view' : '#hex-view');
                    const screen = rect('.xterm-screen');
                    return {
                        pageFits: page.scrollHeight === innerHeight && page.scrollWidth === innerWidth,
                        anchored: rect('header').top === 0 && footer.bottom === innerHeight &&
                            stage.height > 0 && stage.bottom === footer.top,
                        sendVisible: rect('#eol').left >= 0 && rect('#line').width > 0 &&
                            rect('#send').right <= innerWidth,
                        panelFits: panel.height > 0 && panel.top >= stage.top && panel.bottom <= stage.bottom,
                        terminalFits: state.mode !== 'terminal' || (screen.bottom <= panel.bottom + 1 &&
                            panel.bottom - screen.bottom < screen.height / term.rows + 1 &&
                            screen.right <= panel.right + 1)
                    };
                })()""")
                assert all(layout.values()), (width, height, view, layout)
        js(original_size)
        print("PASS: fullscreen/windowed resize keeps all three views and the send bar within the viewport")
        mode("log")
        assert logrows() == seq(1051, 1850)
        js("""window.realFetch=window.fetch;window.fetch=(...a)=>String(a[0]).startsWith('/api/lines?')
            ?Promise.resolve(new Response('{"ok":false}',{status:500})):realFetch(...a)""")
        wheel()
        until("!state.loadingHistory")
        assert js("state.logHasMore") and logrows() == seq(1051, 1850)

        # Force genuine live messages to overtake each real HTTP page at the client.
        js("""window.fetch=async(...a)=>{const res=await realFetch(...a);
            if(String(a[0]).startsWith('/api/lines?'))await new Promise(r=>window.releasePage=r);
            return res}""")
        last = 1850
        for floor in (851, 651, 451, 251, 51, 1):
            wheel()
            until("typeof window.releasePage==='function'")
            write(last + 1, last + 21)
            last += 21
            until(f"state.lines.at(-1)?.text==='ROW{last:06}'")
            js("releasePage();delete window.releasePage")
            until("!state.loadingHistory")
            assert logrows() == seq(floor, last)
        js("window.fetch=realFetch")
        assert not js("state.logHasMore")
        print("PASS: failed page retried; every concurrent 200-row seam matches PTY")

        # More than a full snapshot arrives while offline; restore the already opened prefix.
        js("state.socket.close()")
        write(last + 1, last + 1100)
        last += 1100
        committed(last)
        until(f"state.socketGen>1 && state.connected && state.lines.at(-1)?.text==='ROW{last:06}' && !state.logHasMore")
        assert logrows() == seq(1, last)

        # Hold xterm's completion callbacks. Live bytes and overlapping paint requests still go
        # through the real parser/renderer; assert on the actual scrollback, not internal IDs.
        js("""window.q=[];window.realWrite=term.write.bind(term);
            term.write=(s,cb)=>realWrite(s,cb?()=>q.push(cb):undefined)""")
        mode("terminal")
        until("q.length>0")
        write(last + 1, last + 2)
        last += 2
        until(f"state.lines.at(-1)?.text==='ROW{last:06}'")
        js("document.getElementById('show-tx').click();document.getElementById('show-tx').click()")
        write(last + 1, last + 2)
        last += 2
        wait(lambda: last in termrows(), "terminal enqueued last live chunk")
        js("term.write=realWrite;q.splice(0).forEach(cb=>cb())")
        until("!state.rendering")
        assert termrows() == seq(451, last)
        print("PASS: reconnect backfill and overlapping xterm rebuilds")

        mode("log")
        session("DELETE")
        new = session("POST")
        write(last + 1, last + 10)
        end = last + 10
        until(f"state.liveSessionId==={new} && state.lines.at(-1)?.text==='ROW{end:06}' && !state.logHasMore")
        assert logrows() == seq(1, end)
        select_session(active)
        js("""window.fetch=async(...a)=>{const res=await realFetch(...a);
            if(String(a[0]).startsWith('/api/lines?'))await new Promise(r=>window.releasePage=r);
            return res}""")
        wheel()
        until("typeof window.releasePage==='function'")
        select_session(new)
        js("releasePage();delete window.releasePage;window.fetch=realFetch")
        assert logrows() == seq(last + 1, end)
        select_session(active)
        page_all()
        assert logrows() == seq(651, last)
        select_session(new)
        write(end + 1, end + 1)
        end += 1
        until(f"state.lines.at(-1)?.text==='ROW{end:06}'")
        assert logrows() == seq(last + 1, end)
        print("PASS: same-port session rollover, pinned archived and active sessions")

        # Let the normal live window slide past 5000. Old rows must remain retrievable.
        select_session("latest")
        final = end + 6100

        def stream():
            for first in range(end + 1, final + 1, 64):
                write(first, min(final, first + 63))
                time.sleep(.005)

        sender = threading.Thread(target=stream)
        sender.start()
        sender.join()
        until(f"state.lines.at(-1)?.text==='ROW{final:06}'")
        assert logrows() == seq(final - 4999, final)
        page_all()
        assert logrows() == seq(1, final)
        stored = [int(text[3:9]) for (text,) in db.execute(
            "select text from lines join sessions on lines.session_id=sessions.id "
            "where device=? order by lines.id", (os.ttyname(ports[0][1]),))]
        assert stored == seq(1, final)
        print(f"PASS: 5000-row eviction is pageable; all {final} rows match SQLite exactly once")

        # A long-lived historical view is bounded. It must remain a contiguous prefix and a
        # single click must resume the same target without closing or reopening the PTY.
        write(final + 1, final + 1000)
        committed(final + 1000)
        until("state.paused")
        visible = logrows()
        assert visible == seq(1, visible[-1])
        js("document.getElementById('latest-window').click()")
        final += 1000
        until(f"!state.awaitingBacklog && !state.paused && state.lines.at(-1)?.text==='ROW{final:06}'")
        page_all()
        assert logrows() == seq(1, final)

        session("DELETE")
        raw_session = session("POST")
        write(final + 1, final + 1300, pad=220)
        committed(final + 1300)
        js("location.reload()")
        until(f"typeof state==='object' && state.booted && state.truncated && state.liveSessionId==={raw_session}")
        mode("terminal")
        until("!state.rendering")
        js("term.scrollToTop();termEl.dispatchEvent(new WheelEvent('wheel',{deltaY:-90,cancelable:true}))")
        until("!state.truncated && !state.rendering && !state.loadingHistory")
        assert termrows() == seq(final - 199, final + 1300)
        print("PASS: byte-page boundary inside a serial line replays without loss or overlap")

        # Typing on a history page must resume the live tail, not the last line of that page.
        latest = termrows()[-1]
        until("!pageFirstBtn.disabled")
        js("document.getElementById('page-first').click()")
        until("state.pageMode && !state.loadingHistory && !state.rendering")
        history_rows = termrows()
        assert history_rows and history_rows[-1] < latest
        js("term.scrollToTop()")
        assert js("term.buffer.active.viewportY") == 0
        js("term.focus(); term.paste('Z')")
        until("!state.pageMode && !state.awaitingBacklog && !state.rendering && !state.paused")
        assert termrows()[-1] >= latest
        assert js("term.buffer.active.viewportY === term.buffer.active.baseY")
        print("PASS: typing in a history page returns to the live tail")

        # Multi-port concurrent capture: opening the second PTY must not close the first.
        mode("log")
        other_session = session("POST", dev=1)
        write(final + 1301, final + 1305, dev=0)
        write(28, 35, dev=1)
        wait(lambda: db.execute("select 1 from lines where text=?", (f"ROW{final + 1305:06}",)).fetchone(), "dev0 row")
        wait(lambda: db.execute("select 1 from lines where text=?", ("OTHER000035",)).fetchone(), "dev1 row")
        until("state.activeSessions.length === 2")
        until(f"state.lines.at(-1)?.text==='ROW{final + 1305:06}'")
        assert "OTHER" not in js("logEl.textContent")

        dev1_path = os.ttyname(ports[1][1])
        dev0_path = os.ttyname(ports[0][1])
        until(f"[...deviceSel.options].some(o => o.value === {json.dumps(dev1_path)})")
        js(f"deviceSel.value={json.dumps(dev1_path)};deviceSel.dispatchEvent(new Event('change'))")
        until(f"!state.awaitingBacklog && state.liveSessionId === {other_session}")
        until("state.lines.at(-1)?.text==='OTHER000035'")
        assert "ROW" not in js("logEl.textContent")
        assert js("portBtn.textContent") == "关闭"
        assert js("statusText.textContent").find("共 2 路采集中") != -1

        # Send a line from the browser to port 1 and verify the PTY master receives it.
        js("lineInput.value='hi-port1';sendBtn.click()")
        wait(lambda: select.select([ports[1][0]], [], [], 0)[0], "port 1 tx")
        assert b"hi-port1\r" in os.read(ports[1][0], 64)

        # Close only port 1 from the web button; port 0 must keep capturing live.
        js("portBtn.click()")
        until(f"state.activeSessions.length === 1 && state.activeSessions[0].id === {raw_session}")
        js(f"deviceSel.value={json.dumps(dev0_path)};deviceSel.dispatchEvent(new Event('change'))")
        until(f"!state.awaitingBacklog && state.liveSessionId === {raw_session} && portBtn.textContent === '关闭'")
        write(final + 1306, final + 1308, dev=0)
        until(f"state.lines.at(-1)?.text==='ROW{final + 1308:06}'")
        print("PASS: multi-port concurrent capture, isolated live streams, targeted tx and independent close")


if __name__ == "__main__":
    run()

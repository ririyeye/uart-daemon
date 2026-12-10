use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{sync_channel, SyncSender, TrySendError};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::JoinHandle;

use tokio::sync::broadcast;
use tracing::{info, warn};

use crate::bus::{LiveEvent, SessionNote};
use crate::capture::{clip_source, io_loop, Stats, WriteReq, MAX_WRITE};
use crate::config::PortConfig;
use crate::db::{clamp_tail_bytes, ChunkRow, Db, LineRow, SessionRow, TAIL_LINES};
use crate::serial::{open_port, wake_pair, WakeTx};
use crate::timeutil::stamp;

#[derive(Clone)]
pub struct App {
    inner: Arc<Inner>,
}

struct Inner {
    db: Arc<Db>,
    slots: Mutex<Slots>,
    live: broadcast::Sender<LiveEvent>,
}

struct Slots {
    capture: Option<Capture>,
    last_error: Option<String>,
}

struct Capture {
    session_id: i64,
    device: String,
    stop: Arc<AtomicBool>,
    write_tx: SyncSender<WriteReq>,
    wake: WakeTx,
    join: Option<JoinHandle<()>>,
    stats: Arc<Stats>,
}

impl Drop for Capture {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.wake.notify();
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

impl Capture {
    fn running(&self) -> bool {
        self.join.as_ref().is_some_and(|join| !join.is_finished())
    }
}

pub struct Status {
    pub active: bool,
    pub error: Option<String>,
    pub session: Option<SessionRow>,
    pub rx_bytes: u64,
    pub tx_bytes: u64,
    pub last_rx_wall_ns: Option<i64>,
    pub latest_id: Option<i64>,
}

#[derive(Clone)]
pub enum BacklogTarget {
    Latest,
    Session(i64),
    Device(String),
}

pub struct Backlog {
    pub session: Option<SessionRow>,
    pub active_session_id: Option<i64>,
    pub device: Option<String>,
    pub show_marker: bool,
    pub history_lines: Vec<LineRow>,
    pub history_has_more: bool,
    pub lines_have_more: bool,
    pub chunks: Vec<ChunkRow>,
    pub lines: Vec<LineRow>,
    pub base_offset: u64,
    pub truncated: bool,
    pub rx_bytes: u64,
    pub tx_bytes: u64,
    pub last_rx_wall_ns: Option<i64>,
}

impl App {
    pub fn new(db: Arc<Db>) -> Self {
        let (live, _) = broadcast::channel(4096);
        Self {
            inner: Arc::new(Inner {
                db,
                slots: Mutex::new(Slots {
                    capture: None,
                    last_error: None,
                }),
                live,
            }),
        }
    }

    pub fn db(&self) -> Arc<Db> {
        Arc::clone(&self.inner.db)
    }

    pub fn subscribe(&self) -> broadcast::Receiver<LiveEvent> {
        self.inner.live.subscribe()
    }

    pub fn note_ports_changed(&self) {
        let _ = self.inner.live.send(LiveEvent::Ports);
    }

    pub fn open(&self, mut cfg: PortConfig) -> Result<SessionRow, String> {
        cfg.validate()?;
        cfg.device = crate::ports::normalize_device(&cfg.device);
        let port = open_port(&cfg)?;
        let (wake_r, wake_w) = wake_pair().map_err(|err| format!("创建唤醒通道失败: {err}"))?;
        let db = Arc::clone(&self.inner.db);
        let live = self.inner.live.clone();
        {
            let mut slots = self.slots();
            self.reap(&mut slots);
            slots.capture.take();
            slots.last_error = None;
        }
        let session = db
            .insert_session(&cfg, stamp())
            .map_err(|err| format!("数据库错误: {err:#}"))?;
        let (write_tx, write_rx) = sync_channel(256);
        let stop = Arc::new(AtomicBool::new(false));
        let stats = Arc::new(Stats::new());
        let stop_thread = Arc::clone(&stop);
        let stats_thread = Arc::clone(&stats);
        let db_thread = Arc::clone(&db);
        let live_thread = live.clone();
        let session_id = session.id;
        let join = match std::thread::Builder::new()
            .name("uart-io".into())
            .spawn(move || {
                io_loop(
                    port,
                    write_rx,
                    wake_r,
                    stop_thread,
                    db_thread,
                    live_thread,
                    session_id,
                    stats_thread,
                )
            }) {
            Ok(join) => join,
            Err(err) => {
                let _ = db.end_session(session_id, stamp());
                return Err(format!("启动采集线程失败: {err}"));
            }
        };
        {
            let mut slots = self.slots();
            slots.capture = Some(Capture {
                session_id,
                device: cfg.device.clone(),
                stop,
                write_tx,
                wake: wake_w,
                join: Some(join),
                stats,
            });
        }
        let _ = live.send(LiveEvent::Session(Arc::new(SessionNote {
            active: true,
            session: Some(session.clone()),
            error: None,
        })));
        if let Err(err) = db.save_last_port(&cfg, stamp()) {
            warn!("保存串口状态失败: {err:#}");
        }
        info!(session = session.id, device = %session.device, baud = session.baud, "串口已打开");
        Ok(session)
    }

    pub fn close(&self) -> Result<(), String> {
        self.close_if_current(None)
    }

    pub fn close_if_current(&self, expected: Option<i64>) -> Result<(), String> {
        let mut slots = self.slots();
        if expected.is_some() && slots.capture.as_ref().map(|c| c.session_id) != expected {
            return Err("串口会话已切换，请按当前状态重试".into());
        }
        slots.capture.take();
        slots.last_error = None;
        Ok(())
    }

    pub fn write(&self, data: &[u8], source: &str) -> Result<usize, String> {
        self.write_if_current(data, source, None)
    }

    pub fn write_if_current(
        &self,
        data: &[u8],
        source: &str,
        expected: Option<i64>,
    ) -> Result<usize, String> {
        if data.is_empty() {
            return Ok(0);
        }
        if data.len() > MAX_WRITE {
            return Err("单次发送超过 1MB".into());
        }
        let mut slots = self.slots();
        self.reap(&mut slots);
        let Some(capture) = slots.capture.as_ref().filter(|capture| capture.running()) else {
            return Err("串口未打开".into());
        };
        if expected.is_some_and(|id| id != capture.session_id) {
            return Err("串口会话已切换，数据未发送".into());
        }
        let req = WriteReq {
            data: data.to_vec(),
            source: clip_source(source),
        };
        match capture.write_tx.try_send(req) {
            Ok(()) => {
                capture.wake.notify();
                Ok(data.len())
            }
            Err(TrySendError::Full(_)) => Err("发送队列已满，稍后再试".into()),
            Err(TrySendError::Disconnected(_)) => Err("串口线程已退出".into()),
        }
    }

    pub fn status(&self) -> anyhow::Result<Status> {
        let (active, error) = {
            let mut slots = self.slots();
            self.reap(&mut slots);
            let active = slots
                .capture
                .as_ref()
                .filter(|capture| capture.running())
                .map(|capture| (capture.session_id, Arc::clone(&capture.stats)));
            (active, slots.last_error.clone())
        };
        let latest_id = self.inner.db.latest_id()?;
        let Some((session_id, stats)) = active else {
            return Ok(Status {
                active: false,
                error,
                session: None,
                rx_bytes: 0,
                tx_bytes: 0,
                last_rx_wall_ns: None,
                latest_id,
            });
        };
        let session = self.inner.db.session(session_id)?;
        let (rx_bytes, tx_bytes, last_rx_wall_ns) = stats.snapshot();
        Ok(Status {
            active: session.is_some(),
            error,
            session,
            rx_bytes,
            tx_bytes,
            last_rx_wall_ns,
            latest_id,
        })
    }

    pub fn active_device(&self) -> Option<String> {
        let mut slots = self.slots();
        self.reap(&mut slots);
        slots
            .capture
            .as_ref()
            .filter(|capture| capture.running())
            .map(|capture| capture.device.clone())
    }

    pub fn load_backlog(&self, target: BacklogTarget, max_bytes: usize) -> anyhow::Result<Backlog> {
        match target {
            BacklogTarget::Session(id) => self.load_session_backlog(id, max_bytes),
            BacklogTarget::Device(device) => self.load_device_backlog(&device, max_bytes),
            BacklogTarget::Latest => match self.latest_device()? {
                Some(device) => self.load_device_backlog(&device, max_bytes),
                None => Ok(self.empty_backlog(self.active_capture().0)),
            },
        }
    }

    fn latest_device(&self) -> anyhow::Result<Option<String>> {
        if let Some(device) = self.active_device() {
            return Ok(Some(device));
        }
        if let Some(saved) = self.inner.db.load_last_port()? {
            return Ok(Some(saved.device));
        }
        if let Some(id) = self.inner.db.latest_id()? {
            if let Some(row) = self.inner.db.session(id)? {
                return Ok(Some(row.device));
            }
        }
        Ok(None)
    }

    fn load_device_backlog(&self, device: &str, max_bytes: usize) -> anyhow::Result<Backlog> {
        let (active_id, stats) = self.active_capture();
        let active_session = match active_id {
            Some(id) => self.inner.db.session(id)?,
            None => None,
        };
        let live = active_session
            .as_ref()
            .is_some_and(|row| crate::ports::same_device(&row.device, device));
        let session = if live {
            active_session.clone()
        } else {
            self.inner.db.latest_session_for_device(device)?
        };
        // If another client reopens the port while we are reading, a newer session
        // must never appear in the prefix before this session.
        let history = if let Some(id) = active_id.filter(|_| live) {
            self.inner
                .db
                .prior_session_lines(device, id, crate::db::HISTORY_LINES)?
        } else {
            self.inner
                .db
                .history_lines(device, None, None, crate::db::HISTORY_LINES)?
        };
        let (chunks, lines, base_offset, truncated, rx_bytes, tx_bytes, last_rx) = if live {
            let session_id = active_id.expect("live 时有会话");
            let window = self
                .inner
                .db
                .tail_chunks(session_id, clamp_tail_bytes(Some(max_bytes)))?;
            let lines = self
                .inner
                .db
                .session_lines_before(session_id, None, TAIL_LINES)?;
            let (rx_bytes, tx_bytes, last_rx) = stats.map(|stats| stats.snapshot()).unwrap_or((
                active_session
                    .as_ref()
                    .map(|row| row.rx_bytes.max(0) as u64)
                    .unwrap_or(0),
                active_session
                    .as_ref()
                    .map(|row| row.tx_bytes.max(0) as u64)
                    .unwrap_or(0),
                None,
            ));
            (
                window.chunks,
                lines,
                window.base_offset,
                window.truncated,
                rx_bytes,
                tx_bytes,
                last_rx,
            )
        } else {
            (
                Vec::new(),
                crate::db::HistoryPage {
                    lines: Vec::new(),
                    has_more: false,
                },
                0,
                false,
                session.as_ref().map_or(0, |row| row.rx_bytes.max(0) as u64),
                session.as_ref().map_or(0, |row| row.tx_bytes.max(0) as u64),
                None,
            )
        };
        Ok(Backlog {
            session,
            active_session_id: active_id,
            device: Some(device.to_string()),
            show_marker: live,
            history_lines: history.lines,
            history_has_more: history.has_more,
            chunks,
            lines_have_more: lines.has_more,
            lines: lines.lines,
            base_offset,
            truncated,
            rx_bytes,
            tx_bytes,
            last_rx_wall_ns: last_rx,
        })
    }

    fn load_session_backlog(&self, session_id: i64, max_bytes: usize) -> anyhow::Result<Backlog> {
        let (active_id, stats) = self.active_capture();
        let Some(session) = self.inner.db.session(session_id)? else {
            anyhow::bail!("会话 {session_id} 不存在");
        };
        let window = self
            .inner
            .db
            .tail_chunks(session_id, clamp_tail_bytes(Some(max_bytes)))?;
        let lines = self
            .inner
            .db
            .session_lines_before(session_id, None, TAIL_LINES)?;
        let live = active_id == Some(session_id);
        let (rx_bytes, tx_bytes, last_rx_wall_ns) = if live {
            stats.map(|item| item.snapshot()).unwrap_or((
                session.rx_bytes.max(0) as u64,
                session.tx_bytes.max(0) as u64,
                None,
            ))
        } else {
            (
                session.rx_bytes.max(0) as u64,
                session.tx_bytes.max(0) as u64,
                None,
            )
        };
        Ok(Backlog {
            device: Some(session.device.clone()),
            show_marker: false,
            history_lines: Vec::new(),
            history_has_more: false,
            session: Some(session),
            active_session_id: active_id,
            chunks: window.chunks,
            lines_have_more: lines.has_more,
            lines: lines.lines,
            base_offset: window.base_offset,
            truncated: window.truncated,
            rx_bytes,
            tx_bytes,
            last_rx_wall_ns,
        })
    }

    fn empty_backlog(&self, active_id: Option<i64>) -> Backlog {
        Backlog {
            session: None,
            active_session_id: active_id,
            device: None,
            show_marker: false,
            history_lines: Vec::new(),
            history_has_more: false,
            chunks: Vec::new(),
            lines_have_more: false,
            lines: Vec::new(),
            base_offset: 0,
            truncated: false,
            rx_bytes: 0,
            tx_bytes: 0,
            last_rx_wall_ns: None,
        }
    }

    fn active_capture(&self) -> (Option<i64>, Option<Arc<Stats>>) {
        let mut slots = self.slots();
        self.reap(&mut slots);
        match slots.capture.as_ref().filter(|capture| capture.running()) {
            Some(capture) => (Some(capture.session_id), Some(Arc::clone(&capture.stats))),
            None => (None, None),
        }
    }

    fn reap(&self, slots: &mut Slots) {
        let finished = slots
            .capture
            .as_ref()
            .is_some_and(|capture| !capture.running());
        if !finished {
            return;
        }
        if let Some(err) = slots
            .capture
            .as_ref()
            .and_then(|capture| capture.stats.error())
        {
            slots.last_error = Some(err);
        }
        slots.capture.take();
    }

    fn slots(&self) -> MutexGuard<'_, Slots> {
        self.inner
            .slots
            .lock()
            .unwrap_or_else(|err| err.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{reconstruct_line, temp_db};
    use crate::linebuf::Dir;
    use serialport::SerialPort;
    use std::io::{Read, Write};
    use std::time::{Duration, Instant};

    #[test]
    fn stale_browser_input_never_reaches_the_current_write_queue() {
        let tmp = temp_db();
        let app = App::new(Arc::clone(&tmp.db));
        let (write_tx, writes) = sync_channel(2);
        let (_rx, wake) = wake_pair().unwrap();
        // Keep a capture slot live without opening a device; inspect its actual send queue.
        let (finish, finished) = std::sync::mpsc::channel::<()>();
        app.slots().capture = Some(Capture {
            session_id: 2,
            device: "test".into(),
            stop: Arc::new(AtomicBool::new(false)),
            write_tx,
            wake,
            join: Some(std::thread::spawn(move || {
                let _ = finished.recv();
            })),
            stats: Arc::new(Stats::new()),
        });
        assert!(app.write_if_current(b"old", "web", Some(1)).is_err());
        assert!(writes.try_recv().is_err());
        app.write_if_current(b"current", "web", Some(2)).unwrap();
        app.write(b"legacy", "api").unwrap();
        assert_eq!(writes.try_recv().unwrap().data, b"current");
        assert_eq!(writes.try_recv().unwrap().data, b"legacy");
        drop(finish);
    }

    #[cfg(unix)]
    #[test]
    fn pty_roundtrip_keeps_time_and_raw_bytes() {
        let (master, slave) = serialport::TTYPort::pair().expect("pty");
        let path = slave.name().expect("slave path");
        drop(slave);
        roundtrip(master, path);
    }

    #[cfg(windows)]
    #[test]
    #[ignore = "需要 UART_TEST_PORT 和 UART_TEST_PEER 指向一对互连的 COM 口"]
    fn com_pair_roundtrip() {
        let path = std::env::var("UART_TEST_PORT").expect("UART_TEST_PORT");
        let peer = std::env::var("UART_TEST_PEER").expect("UART_TEST_PEER");
        let master = serialport::new(peer, 115200)
            .dtr_on_open(false)
            .open_native()
            .expect("打开对端 COM 口");
        roundtrip(master, path);
    }

    fn roundtrip(mut master: crate::serial::Port, path: String) {
        let tmp = temp_db();
        let app = App::new(Arc::clone(&tmp.db));
        let session = app
            .open(PortConfig {
                device: path,
                baud: 115200,
                data_bits: 8,
                parity: "none".into(),
                stop_bits: "1".into(),
                flow: "none".into(),
                dtr: false,
                rts: false,
                exclusive: cfg!(windows),
            })
            .expect("打开采集串口");

        assert!(app.close_if_current(Some(session.id - 1)).is_err());
        master.write_all(b"hello\n").unwrap();
        let line = wait_line(&tmp.db, session.id, "hello");
        let span = tmp
            .db
            .chunks_span(session.id, line.start_chunk_id, line.end_chunk_id)
            .unwrap();
        assert_eq!(
            reconstruct_line(&span, &line).as_deref(),
            Some(b"hello".as_slice())
        );
        assert!(line.start_wall_ns > 1_000_000_000_000_000_000);
        assert!(line.start_mono_ns > 0);
        assert!(!line.broken);

        assert!(app
            .write_if_current(b"stale\r", "test", Some(session.id - 1))
            .is_err());
        app.write_if_current(b"ping\r", "test", Some(session.id))
            .unwrap();
        master.set_timeout(Duration::from_millis(200)).unwrap();
        let mut got = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline && !got.windows(5).any(|w| w == b"ping\r") {
            let mut buf = [0u8; 64];
            match master.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => got.extend_from_slice(&buf[..n]),
                Err(err) if err.kind() == std::io::ErrorKind::TimedOut => continue,
                Err(err) => panic!("read master: {err}"),
            }
        }
        assert!(got.windows(5).any(|w| w == b"ping\r"), "master saw {got:?}");
        let tx = wait_line(&tmp.db, session.id, "ping");
        assert_eq!(tx.dir, Dir::Tx);
        assert!(tx.start_mono_ns >= line.start_mono_ns);
        let chunks = tmp.db.tail_chunks(session.id, 8192).unwrap();
        let tx_chunk = chunks
            .chunks
            .iter()
            .find(|chunk| chunk.dir == Dir::Tx)
            .unwrap();
        assert_eq!(tx_chunk.data, b"ping\r");
        assert_eq!(tx_chunk.source.as_deref(), Some("test"));
        app.close_if_current(Some(session.id)).unwrap();
        assert!(!app.status().unwrap().active);
        let ended = tmp.db.session(session.id).unwrap().unwrap();
        assert!(ended.ended_mono_ns.is_some());
        assert_eq!((ended.rx_bytes, ended.tx_bytes), (6, 5));
    }

    fn wait_line(db: &Db, session: i64, text: &str) -> crate::db::LineRow {
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let lines = db.lines_tail(session, 30).unwrap();
            if let Some(line) = lines.into_iter().find(|line| line.text == text) {
                return line;
            }
            if Instant::now() > deadline {
                panic!("timed out waiting for {text:?}");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

//! 会话与串口开关。

mod backlog;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{sync_channel, SyncSender, TrySendError};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::JoinHandle;

use tokio::sync::broadcast;
use tracing::{info, warn};

use crate::bus::{LiveEvent, SessionNote};
use crate::capture::{
    clip_source, io_loop, persist_loop, CaptureQueue, Stats, WriteReq, MAX_WRITE,
};
use crate::config::PortConfig;
use crate::db::{ChunkRow, Db, LineRow, SessionRow};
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
    io_join: Option<JoinHandle<()>>,
    db_join: Option<JoinHandle<()>>,
    stats: Arc<Stats>,
}

impl Drop for Capture {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.wake.notify();
        if let Some(join) = self.io_join.take() {
            let _ = join.join();
        }
        if let Some(join) = self.db_join.take() {
            let _ = join.join();
        }
    }
}

impl Capture {
    fn running(&self) -> bool {
        self.io_join
            .as_ref()
            .is_some_and(|join| !join.is_finished())
    }

    fn detach_db(mut self) {
        if let Some(join) = self.io_join.take() {
            let _ = join.join();
        }
        // 串口线程已自行结束时，让写库线程在后台把缓冲里的数据刷完即可，避免阻塞状态接口。
        let _ = self.db_join.take();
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
        let (reaped, previous) = {
            let mut slots = self.slots();
            let reaped = self.reap(&mut slots);
            let previous = slots.capture.take();
            slots.last_error = None;
            (reaped, previous)
        };
        if let Some(capture) = reaped {
            capture.detach_db();
        }
        drop(previous);
        let session = db
            .insert_session(&cfg, stamp())
            .map_err(|err| format!("数据库错误: {err:#}"))?;
        let (write_tx, write_rx) = sync_channel(256);
        let stop = Arc::new(AtomicBool::new(false));
        let stats = Arc::new(Stats::new());
        let queue = Arc::new(CaptureQueue::new());
        let session_id = session.id;

        let db_thread = Arc::clone(&db);
        let live_thread = live.clone();
        let queue_db = Arc::clone(&queue);
        let stats_db = Arc::clone(&stats);
        let db_join = match std::thread::Builder::new()
            .name("uart-db".into())
            .spawn(move || persist_loop(session_id, db_thread, live_thread, queue_db, stats_db))
        {
            Ok(join) => join,
            Err(err) => {
                let _ = db.end_session(session_id, stamp());
                return Err(format!("启动写库线程失败: {err}"));
            }
        };

        let stop_thread = Arc::clone(&stop);
        let queue_io = Arc::clone(&queue);
        let stats_io = Arc::clone(&stats);
        let io_join = match std::thread::Builder::new()
            .name("uart-io".into())
            .spawn(move || io_loop(port, write_rx, wake_r, stop_thread, queue_io, stats_io))
        {
            Ok(join) => join,
            Err(err) => {
                queue.finish(None, stamp());
                let _ = db_join.join();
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
                io_join: Some(io_join),
                db_join: Some(db_join),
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
        let old = {
            let mut slots = self.slots();
            if expected.is_some() && slots.capture.as_ref().map(|c| c.session_id) != expected {
                return Err("串口会话已切换，请按当前状态重试".into());
            }
            slots.last_error = None;
            slots.capture.take()
        };
        drop(old);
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
        let (reaped, result) = {
            let mut slots = self.slots();
            let reaped = self.reap(&mut slots);
            let res = match slots.capture.as_ref().filter(|capture| capture.running()) {
                None => Err("串口未打开".into()),
                Some(capture) if expected.is_some_and(|id| id != capture.session_id) => {
                    Err("串口会话已切换，数据未发送".into())
                }
                Some(capture) => {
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
            };
            (reaped, res)
        };
        if let Some(capture) = reaped {
            capture.detach_db();
        }
        result
    }

    pub fn status(&self) -> anyhow::Result<Status> {
        let (reaped, active, error) = {
            let mut slots = self.slots();
            let reaped = self.reap(&mut slots);
            let active = slots
                .capture
                .as_ref()
                .filter(|capture| capture.running())
                .map(|capture| (capture.session_id, Arc::clone(&capture.stats)));
            (reaped, active, slots.last_error.clone())
        };
        if let Some(capture) = reaped {
            capture.detach_db();
        }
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
        let (reaped, device) = {
            let mut slots = self.slots();
            let reaped = self.reap(&mut slots);
            let device = slots
                .capture
                .as_ref()
                .filter(|capture| capture.running())
                .map(|capture| capture.device.clone());
            (reaped, device)
        };
        if let Some(capture) = reaped {
            capture.detach_db();
        }
        device
    }

    pub(in crate::app) fn active_capture(&self) -> (Option<i64>, Option<Arc<Stats>>) {
        let (reaped, active) = {
            let mut slots = self.slots();
            let reaped = self.reap(&mut slots);
            let active = match slots.capture.as_ref().filter(|capture| capture.running()) {
                Some(capture) => (Some(capture.session_id), Some(Arc::clone(&capture.stats))),
                None => (None, None),
            };
            (reaped, active)
        };
        if let Some(capture) = reaped {
            capture.detach_db();
        }
        active
    }

    pub(in crate::app) fn reap(&self, slots: &mut Slots) -> Option<Capture> {
        let finished = slots
            .capture
            .as_ref()
            .is_some_and(|capture| !capture.running());
        if !finished {
            return None;
        }
        if let Some(err) = slots
            .capture
            .as_ref()
            .and_then(|capture| capture.stats.error())
        {
            slots.last_error = Some(err);
        }
        slots.capture.take()
    }

    pub(in crate::app) fn slots(&self) -> MutexGuard<'_, Slots> {
        self.inner
            .slots
            .lock()
            .unwrap_or_else(|err| err.into_inner())
    }
}

#[cfg(test)]
mod tests;

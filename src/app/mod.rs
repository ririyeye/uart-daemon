//! 会话与多串口开关。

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
use crate::ports::same_device;
use crate::serial::{open_port, wake_pair, WakeTx};
use crate::timeutil::stamp;

#[derive(Clone)]
pub struct App {
    inner: Arc<Inner>,
}

struct Inner {
    db: Arc<Db>,
    /// 串行化串口打开/关闭，避免并发操作同一物理设备时互相竞争独占句柄。
    op_lock: Mutex<()>,
    slots: Mutex<Slots>,
    live: broadcast::Sender<LiveEvent>,
}

struct Slots {
    captures: Vec<Capture>,
    last_errors: Vec<(String, String)>,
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

#[derive(Clone)]
pub struct ActiveSession {
    pub session: SessionRow,
    pub rx_bytes: u64,
    pub tx_bytes: u64,
    pub last_rx_wall_ns: Option<i64>,
}

pub struct Status {
    pub active: bool,
    pub error: Option<String>,
    pub errors: Vec<(String, String)>,
    pub session: Option<SessionRow>,
    #[allow(dead_code)]
    pub rx_bytes: u64,
    #[allow(dead_code)]
    pub tx_bytes: u64,
    #[allow(dead_code)]
    pub last_rx_wall_ns: Option<i64>,
    pub sessions: Vec<ActiveSession>,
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
    pub active_sessions: Vec<ActiveSession>,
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
                op_lock: Mutex::new(()),
                slots: Mutex::new(Slots {
                    captures: Vec::new(),
                    last_errors: Vec::new(),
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
        let _op = self
            .inner
            .op_lock
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let db = Arc::clone(&self.inner.db);
        let live = self.inner.live.clone();
        // 只替换同一物理设备的旧会话，不影响其他正在采集的串口。
        let (reaped, previous_same) = {
            let mut slots = self.slots();
            let reaped = self.reap(&mut slots);
            let previous_same = take_by_device(&mut slots.captures, &cfg.device);
            clear_device_error(&mut slots.last_errors, &cfg.device);
            (reaped, previous_same)
        };
        detach_all(reaped);
        drop(previous_same);

        let port = open_port(&cfg)?;
        let (wake_r, wake_w) = wake_pair().map_err(|err| format!("创建唤醒通道失败: {err}"))?;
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
            .name(format!("uart-db-{session_id}"))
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
            .name(format!("uart-io-{session_id}"))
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
            slots.captures.push(Capture {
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

    #[allow(dead_code)]
    pub fn close(&self) -> Result<(), String> {
        self.close_target(None, None)
    }

    #[allow(dead_code)]
    pub fn close_if_current(&self, expected: Option<i64>) -> Result<(), String> {
        self.close_target(expected, None)
    }

    pub fn close_target(&self, expected: Option<i64>, device: Option<&str>) -> Result<(), String> {
        let _op = self
            .inner
            .op_lock
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let device = device
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(crate::ports::normalize_device);
        let (reaped, result) = {
            let mut slots = self.slots();
            let reaped = self.reap(&mut slots);
            let res: Result<(Vec<Capture>, Option<String>), String> =
                if let Some(expected_id) = expected {
                    if let Some(pos) = slots
                        .captures
                        .iter()
                        .position(|capture| capture.session_id == expected_id)
                    {
                        if let Some(ref dev) = device {
                            if !same_device(&slots.captures[pos].device, dev) {
                                Err("串口会话已切换，请按当前状态重试".into())
                            } else {
                                let cap = slots.captures.remove(pos);
                                let dev_name = cap.device.clone();
                                clear_device_error(&mut slots.last_errors, &dev_name);
                                Ok((vec![cap], Some(dev_name)))
                            }
                        } else {
                            let cap = slots.captures.remove(pos);
                            let dev_name = cap.device.clone();
                            clear_device_error(&mut slots.last_errors, &dev_name);
                            Ok((vec![cap], Some(dev_name)))
                        }
                    } else {
                        Err("串口会话已切换，请按当前状态重试".into())
                    }
                } else if let Some(ref dev) = device {
                    let removed = take_by_device(&mut slots.captures, dev);
                    clear_device_error(&mut slots.last_errors, dev);
                    Ok((removed, Some(dev.clone())))
                } else {
                    let removed = std::mem::take(&mut slots.captures);
                    slots.last_errors.clear();
                    Ok((removed, None))
                };
            (reaped, res)
        };
        detach_all(reaped);
        let (removed, closed_device) = result?;
        drop(removed);
        match closed_device {
            Some(dev) => {
                if let Err(err) = self.inner.db.mark_port_closed(&dev) {
                    warn!(device = %dev, "更新串口关闭状态失败: {err:#}");
                }
            }
            None => {
                if let Err(err) = self.inner.db.mark_all_ports_closed() {
                    warn!("更新全部串口关闭状态失败: {err:#}");
                }
            }
        }
        Ok(())
    }

    /// 进程退出时关闭全部活跃串口，但保留数据库中各串口的打开状态以便下次自动恢复。
    pub fn shutdown(&self) {
        let _op = self
            .inner
            .op_lock
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let (reaped, removed) = {
            let mut slots = self.slots();
            let reaped = self.reap(&mut slots);
            let removed = std::mem::take(&mut slots.captures);
            (reaped, removed)
        };
        detach_all(reaped);
        drop(removed);
    }

    #[allow(dead_code)]
    pub fn write(&self, data: &[u8], source: &str) -> Result<usize, String> {
        self.write_target(data, source, None, None)
    }

    pub fn write_if_current(
        &self,
        data: &[u8],
        source: &str,
        expected: Option<i64>,
    ) -> Result<usize, String> {
        self.write_target(data, source, expected, None)
    }

    pub fn write_target(
        &self,
        data: &[u8],
        source: &str,
        expected: Option<i64>,
        device: Option<&str>,
    ) -> Result<usize, String> {
        if data.is_empty() {
            return Ok(0);
        }
        if data.len() > MAX_WRITE {
            return Err("单次发送超过 1MB".into());
        }
        let device = device
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(crate::ports::normalize_device);
        let (reaped, result) = {
            let mut slots = self.slots();
            let reaped = self.reap(&mut slots);
            let res = select_write_target(&slots.captures, expected, device.as_deref()).and_then(
                |capture| {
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
                },
            );
            (reaped, res)
        };
        detach_all(reaped);
        result
    }

    pub fn status(&self) -> anyhow::Result<Status> {
        let (sessions, errors) = self.snapshot_active_and_errors()?;
        let latest_id = self.inner.db.latest_id()?;
        let error = errors.last().map(|(_, message)| message.clone());
        let primary = sessions.last().cloned();
        Ok(Status {
            active: !sessions.is_empty(),
            error,
            errors,
            rx_bytes: primary.as_ref().map_or(0, |s| s.rx_bytes),
            tx_bytes: primary.as_ref().map_or(0, |s| s.tx_bytes),
            last_rx_wall_ns: primary.as_ref().and_then(|s| s.last_rx_wall_ns),
            session: primary.map(|s| s.session),
            sessions,
            latest_id,
        })
    }

    pub(in crate::app) fn snapshot_active_sessions(&self) -> anyhow::Result<Vec<ActiveSession>> {
        Ok(self.snapshot_active_and_errors()?.0)
    }

    fn snapshot_active_and_errors(
        &self,
    ) -> anyhow::Result<(Vec<ActiveSession>, Vec<(String, String)>)> {
        let (reaped, active, errors) = {
            let mut slots = self.slots();
            let reaped = self.reap(&mut slots);
            let active: Vec<(i64, Arc<Stats>)> = slots
                .captures
                .iter()
                .filter(|capture| capture.running())
                .map(|capture| (capture.session_id, Arc::clone(&capture.stats)))
                .collect();
            (reaped, active, slots.last_errors.clone())
        };
        detach_all(reaped);
        let mut sessions = Vec::with_capacity(active.len());
        for (session_id, stats) in active {
            if let Some(session) = self.inner.db.session(session_id)? {
                let (rx_bytes, tx_bytes, last_rx_wall_ns) = stats.snapshot();
                sessions.push(ActiveSession {
                    session,
                    rx_bytes,
                    tx_bytes,
                    last_rx_wall_ns,
                });
            }
        }
        Ok((sessions, errors))
    }

    pub fn active_devices(&self) -> Vec<String> {
        let (reaped, devices) = {
            let mut slots = self.slots();
            let reaped = self.reap(&mut slots);
            let devices = slots
                .captures
                .iter()
                .filter(|capture| capture.running())
                .map(|capture| capture.device.clone())
                .collect();
            (reaped, devices)
        };
        detach_all(reaped);
        devices
    }

    pub fn active_device(&self) -> Option<String> {
        self.active_devices().pop()
    }

    pub(in crate::app) fn active_capture_for_device(
        &self,
        device: &str,
    ) -> (Option<i64>, Option<Arc<Stats>>) {
        let (reaped, active) = {
            let mut slots = self.slots();
            let reaped = self.reap(&mut slots);
            let active = slots
                .captures
                .iter()
                .rev()
                .find(|capture| capture.running() && same_device(&capture.device, device))
                .map(|capture| (Some(capture.session_id), Some(Arc::clone(&capture.stats))))
                .unwrap_or((None, None));
            (reaped, active)
        };
        detach_all(reaped);
        active
    }

    pub(in crate::app) fn active_capture_for_session(&self, session_id: i64) -> Option<Arc<Stats>> {
        let (reaped, stats) = {
            let mut slots = self.slots();
            let reaped = self.reap(&mut slots);
            let stats = slots
                .captures
                .iter()
                .find(|capture| capture.running() && capture.session_id == session_id)
                .map(|capture| Arc::clone(&capture.stats));
            (reaped, stats)
        };
        detach_all(reaped);
        stats
    }

    pub(in crate::app) fn reap(&self, slots: &mut Slots) -> Vec<Capture> {
        let mut reaped = Vec::new();
        let mut i = 0;
        while i < slots.captures.len() {
            if !slots.captures[i].running() {
                let capture = slots.captures.remove(i);
                if let Some(err) = capture.stats.error() {
                    set_device_error(&mut slots.last_errors, &capture.device, err);
                }
                reaped.push(capture);
            } else {
                i += 1;
            }
        }
        reaped
    }

    pub(in crate::app) fn slots(&self) -> MutexGuard<'_, Slots> {
        self.inner
            .slots
            .lock()
            .unwrap_or_else(|err| err.into_inner())
    }
}

fn select_write_target<'a>(
    captures: &'a [Capture],
    expected: Option<i64>,
    device: Option<&str>,
) -> Result<&'a Capture, String> {
    let running: Vec<&Capture> = captures.iter().filter(|c| c.running()).collect();
    if let Some(id) = expected {
        if running.is_empty() {
            return Err("串口未打开".into());
        }
        let Some(capture) = running.into_iter().find(|c| c.session_id == id) else {
            return Err("串口会话已切换，数据未发送".into());
        };
        if let Some(dev) = device {
            if !same_device(&capture.device, dev) {
                return Err("串口会话已切换，数据未发送".into());
            }
        }
        return Ok(capture);
    }
    if let Some(dev) = device {
        return running
            .into_iter()
            .rev()
            .find(|c| same_device(&c.device, dev))
            .ok_or_else(|| format!("串口未打开: {dev}"));
    }
    match running.as_slice() {
        [] => Err("串口未打开".into()),
        [single] => Ok(single),
        _ => Err("当前打开了多个串口，请指定 device 或 session_id".into()),
    }
}

fn take_by_device(captures: &mut Vec<Capture>, device: &str) -> Vec<Capture> {
    let mut removed = Vec::new();
    let mut i = 0;
    while i < captures.len() {
        if same_device(&captures[i].device, device) {
            removed.push(captures.remove(i));
        } else {
            i += 1;
        }
    }
    removed
}

fn set_device_error(errors: &mut Vec<(String, String)>, device: &str, message: String) {
    clear_device_error(errors, device);
    errors.push((device.to_string(), message));
}

fn clear_device_error(errors: &mut Vec<(String, String)>, device: &str) {
    errors.retain(|(existing, _)| !same_device(existing, device));
}

fn detach_all(reaped: Vec<Capture>) {
    for capture in reaped {
        capture.detach_db();
    }
}

#[cfg(test)]
mod tests;

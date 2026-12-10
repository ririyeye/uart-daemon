use std::io::{self, Write};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::mpsc::Receiver;
use std::sync::{Arc, Mutex};
use tracing::{debug, warn};

use crate::bus::{ChunkMsg, LinesMsg, LiveEvent, SessionNote};
use crate::db::Db;
use crate::linebuf::{Dir, LineAssembler};
use crate::serial::{read_or_wake, Port, WakeRx};
use crate::timeutil::stamp;

pub const MAX_WRITE: usize = 1024 * 1024;

pub struct WriteReq {
    pub data: Vec<u8>,
    pub source: String,
}

pub struct Stats {
    pub rx: AtomicU64,
    pub tx: AtomicU64,
    pub last_rx: AtomicI64,
    error: Mutex<Option<String>>,
}

impl Stats {
    pub fn new() -> Self {
        Self {
            rx: AtomicU64::new(0),
            tx: AtomicU64::new(0),
            last_rx: AtomicI64::new(0),
            error: Mutex::new(None),
        }
    }

    pub fn set_error(&self, message: String) {
        *self.error.lock().unwrap_or_else(|err| err.into_inner()) = Some(message);
    }

    pub fn error(&self) -> Option<String> {
        self.error
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone()
    }

    pub fn snapshot(&self) -> (u64, u64, Option<i64>) {
        let last = self.last_rx.load(Ordering::Relaxed);
        (
            self.rx.load(Ordering::Relaxed),
            self.tx.load(Ordering::Relaxed),
            if last == 0 { None } else { Some(last) },
        )
    }
}

pub fn io_loop(
    mut port: Port,
    write_rx: Receiver<WriteReq>,
    mut wake: WakeRx,
    stop: Arc<AtomicBool>,
    db: Arc<Db>,
    live: tokio::sync::broadcast::Sender<LiveEvent>,
    session_id: i64,
    stats: Arc<Stats>,
) {
    let mut buf = [0u8; 8192];
    let mut rx_asm = LineAssembler::new(Dir::Rx);
    let mut tx_asm = LineAssembler::new(Dir::Tx);
    let mut reason: Option<String> = None;

    loop {
        if stop.load(Ordering::Acquire) {
            break;
        }
        if let Some(message) = drain_writes(
            &mut port,
            &write_rx,
            &db,
            &live,
            &stats,
            session_id,
            &mut tx_asm,
        ) {
            reason = Some(message);
            break;
        }
        if stop.load(Ordering::Acquire) {
            break;
        }
        match read_or_wake(&mut port, &mut wake, &mut buf) {
            Ok(0) => {}
            Ok(n) => {
                if let Err(err) = record(
                    &db,
                    &live,
                    &stats,
                    session_id,
                    Dir::Rx,
                    stamp(),
                    &buf[..n],
                    None,
                    &mut rx_asm,
                ) {
                    reason = Some(format!("写入数据库失败: {err:#}"));
                    break;
                }
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => {
                reason = Some(format!("读取失败: {err}"));
                break;
            }
        }
    }

    let ts = stamp();
    flush_tail(&db, &live, session_id, &mut rx_asm, ts);
    flush_tail(&db, &live, session_id, &mut tx_asm, ts);
    if let Err(err) = db.end_session(session_id, ts) {
        warn!(session_id, "结束会话失败: {err:#}");
    }
    if let Some(message) = &reason {
        stats.set_error(message.clone());
        warn!(session_id, "{message}");
    }
    let session = db.session(session_id).ok().flatten();
    let _ = live.send(LiveEvent::Session(Arc::new(SessionNote {
        active: false,
        session,
        error: reason,
    })));
}

pub fn clip_source(source: &str) -> String {
    let mut end = source.len().min(128);
    while end > 0 && !source.is_char_boundary(end) {
        end -= 1;
    }
    source[..end].to_string()
}

fn drain_writes(
    port: &mut Port,
    write_rx: &Receiver<WriteReq>,
    db: &Db,
    live: &tokio::sync::broadcast::Sender<LiveEvent>,
    stats: &Stats,
    session_id: i64,
    tx_asm: &mut LineAssembler,
) -> Option<String> {
    loop {
        match write_rx.try_recv() {
            Ok(req) => {
                if let Err(err) = port.write_all(&req.data) {
                    return Some(format!("写入失败: {err}"));
                }
                let ts = stamp();
                if let Err(err) = record(
                    db,
                    live,
                    stats,
                    session_id,
                    Dir::Tx,
                    ts,
                    &req.data,
                    Some(req.source.as_str()),
                    tx_asm,
                ) {
                    return Some(format!("写入数据库失败: {err:#}"));
                }
            }
            Err(std::sync::mpsc::TryRecvError::Empty) => return None,
            Err(std::sync::mpsc::TryRecvError::Disconnected) => return Some("发送端已关闭".into()),
        }
    }
}

fn record(
    db: &Db,
    live: &tokio::sync::broadcast::Sender<LiveEvent>,
    stats: &Stats,
    session_id: i64,
    dir: Dir,
    ts: crate::timeutil::Stamp,
    data: &[u8],
    source: Option<&str>,
    asm: &mut LineAssembler,
) -> anyhow::Result<()> {
    let committed = db.commit_chunk(session_id, dir, ts, data, source, asm)?;
    match dir {
        Dir::Rx => {
            stats.rx.fetch_add(data.len() as u64, Ordering::Relaxed);
            stats.last_rx.store(ts.wall_ns, Ordering::Relaxed);
        }
        Dir::Tx => {
            stats.tx.fetch_add(data.len() as u64, Ordering::Relaxed);
        }
    }
    debug!(
        session_id,
        id = committed.chunk_id,
        n = data.len(),
        dir = dir.as_str(),
        "chunk"
    );
    let _ = live.send(LiveEvent::Chunk(Arc::new(ChunkMsg {
        id: committed.chunk_id,
        session_id,
        dir,
        ts_wall_ns: ts.wall_ns,
        ts_mono_ns: ts.mono_ns,
        data: Arc::from(data.to_vec()),
        source: source.map(Arc::<str>::from),
    })));
    if !committed.lines.is_empty() {
        let _ = live.send(LiveEvent::Lines(Arc::new(LinesMsg {
            session_id,
            lines: committed.lines,
        })));
    }
    Ok(())
}

fn flush_tail(
    db: &Db,
    live: &tokio::sync::broadcast::Sender<LiveEvent>,
    session_id: i64,
    asm: &mut LineAssembler,
    ts: crate::timeutil::Stamp,
) {
    let Some(line) = asm.flush_partial(ts.wall_ns, ts.mono_ns) else {
        return;
    };
    match db.insert_lines(session_id, &[line]) {
        Ok(lines) if !lines.is_empty() => {
            let _ = live.send(LiveEvent::Lines(Arc::new(LinesMsg { session_id, lines })));
        }
        Ok(_) => {}
        Err(err) => warn!(session_id, "收尾文本行写入失败: {err:#}"),
    }
}

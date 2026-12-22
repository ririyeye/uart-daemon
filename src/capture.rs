use std::collections::VecDeque;
use std::io::{self, Write};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::mpsc::Receiver;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};
use tracing::{debug, warn};

use crate::bus::{ChunkMsg, LinesMsg, LiveEvent, SessionNote};
use crate::db::{Db, PendingChunk};
use crate::linebuf::{Dir, LineAssembler};
use crate::serial::{read_or_wake, Port, WakeRx};
use crate::timeutil::{stamp, Stamp};

pub const MAX_WRITE: usize = 1024 * 1024;
/// 串口线程到写库线程的内存缓冲上限。数据库卡顿时兜底不阻塞串口。
pub const MAX_QUEUE_BYTES: usize = 32 * 1024 * 1024;
pub const MAX_QUEUE_CHUNKS: usize = 32_768;

const BATCH_MAX_CHUNKS: usize = 128;
const BATCH_MAX_BYTES: usize = 256 * 1024;
const BATCH_WINDOW: Duration = Duration::from_millis(5);
const WARN_INTERVAL: Duration = Duration::from_secs(5);

pub struct WriteReq {
    pub data: Vec<u8>,
    pub source: String,
}

pub struct CapturedChunk {
    pub dir: Dir,
    pub ts: Stamp,
    pub data: Vec<u8>,
    pub source: Option<String>,
}

pub struct Stats {
    pub rx: AtomicU64,
    pub tx: AtomicU64,
    pub last_rx: AtomicI64,
    pub dropped_chunks: AtomicU64,
    pub dropped_bytes: AtomicU64,
    error: Mutex<Option<String>>,
}

impl Stats {
    pub fn new() -> Self {
        Self {
            rx: AtomicU64::new(0),
            tx: AtomicU64::new(0),
            last_rx: AtomicI64::new(0),
            dropped_chunks: AtomicU64::new(0),
            dropped_bytes: AtomicU64::new(0),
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

struct QueueState {
    items: VecDeque<CapturedChunk>,
    bytes: usize,
    dropped_since_pop: u64,
    finished: bool,
    reason: Option<String>,
    end_ts: Option<Stamp>,
}

pub struct CaptureQueue {
    max_bytes: usize,
    max_chunks: usize,
    state: Mutex<QueueState>,
    wake: Condvar,
}

enum BatchResult {
    Batch {
        items: Vec<CapturedChunk>,
        dropped_gap: u64,
    },
    Finished {
        reason: Option<String>,
        end_ts: Stamp,
    },
}

impl CaptureQueue {
    pub fn new() -> Self {
        Self::with_limits(MAX_QUEUE_BYTES, MAX_QUEUE_CHUNKS)
    }

    pub fn with_limits(max_bytes: usize, max_chunks: usize) -> Self {
        Self {
            max_bytes: max_bytes.max(1),
            max_chunks: max_chunks.max(1),
            state: Mutex::new(QueueState {
                items: VecDeque::new(),
                bytes: 0,
                dropped_since_pop: 0,
                finished: false,
                reason: None,
                end_ts: None,
            }),
            wake: Condvar::new(),
        }
    }

    /// 永不阻塞在磁盘或数据库上。缓冲满时丢弃最旧的未落库分片，优先保住串口收发和最新数据。
    pub fn push(&self, chunk: CapturedChunk, stats: &Stats) {
        let len = chunk.data.len();
        if len == 0 {
            return;
        }
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.finished {
            return;
        }
        if len > self.max_bytes {
            state.dropped_since_pop = state.dropped_since_pop.saturating_add(1);
            stats.dropped_chunks.fetch_add(1, Ordering::Relaxed);
            stats.dropped_bytes.fetch_add(len as u64, Ordering::Relaxed);
            return;
        }
        while !state.items.is_empty()
            && (state.bytes.saturating_add(len) > self.max_bytes
                || state.items.len() >= self.max_chunks)
        {
            if let Some(old) = state.items.pop_front() {
                let old_len = old.data.len();
                state.bytes = state.bytes.saturating_sub(old_len);
                state.dropped_since_pop = state.dropped_since_pop.saturating_add(1);
                stats.dropped_chunks.fetch_add(1, Ordering::Relaxed);
                stats
                    .dropped_bytes
                    .fetch_add(old_len as u64, Ordering::Relaxed);
            }
        }
        let was_empty = state.items.is_empty();
        state.bytes = state.bytes.saturating_add(len);
        state.items.push_back(chunk);
        if was_empty || state.items.len() >= BATCH_MAX_CHUNKS || state.bytes >= BATCH_MAX_BYTES {
            self.wake.notify_one();
        }
    }

    pub fn finish(&self, reason: Option<String>, end_ts: Stamp) {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if state.finished {
            return;
        }
        state.finished = true;
        state.reason = reason;
        state.end_ts = Some(end_ts);
        self.wake.notify_all();
    }

    fn is_finished(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .finished
    }

    fn take_batch(&self, max_chunks: usize, max_bytes: usize, window: Duration) -> BatchResult {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        while state.items.is_empty() && !state.finished {
            state = self.wake.wait(state).unwrap_or_else(|err| err.into_inner());
        }
        if state.items.is_empty() && state.finished {
            return BatchResult::Finished {
                reason: state.reason.clone(),
                end_ts: state.end_ts.unwrap_or_else(stamp),
            };
        }
        if !state.finished
            && state.items.len() < max_chunks
            && state.bytes < max_bytes
            && !window.is_zero()
        {
            let deadline = Instant::now() + window;
            while !state.finished && state.items.len() < max_chunks && state.bytes < max_bytes {
                let Some(left) = deadline.checked_duration_since(Instant::now()) else {
                    break;
                };
                let (next, wait_res) = self
                    .wake
                    .wait_timeout(state, left)
                    .unwrap_or_else(|err| err.into_inner());
                state = next;
                if wait_res.timed_out() {
                    break;
                }
            }
        }
        let dropped_gap = std::mem::take(&mut state.dropped_since_pop);
        let mut items = Vec::with_capacity(state.items.len().min(max_chunks));
        let mut taken_bytes = 0usize;
        while let Some(front) = state.items.front() {
            let next_len = front.data.len();
            if !items.is_empty()
                && (items.len() >= max_chunks || taken_bytes.saturating_add(next_len) > max_bytes)
            {
                break;
            }
            let item = state.items.pop_front().expect("front exists");
            state.bytes = state.bytes.saturating_sub(next_len);
            taken_bytes = taken_bytes.saturating_add(next_len);
            items.push(item);
        }
        BatchResult::Batch { items, dropped_gap }
    }
}

/// 串口独占 I/O 线程：只碰串口设备和内存队列，不碰数据库，避免 SQLite 抖动导致串口丢字节。
pub fn io_loop(
    mut port: Port,
    write_rx: Receiver<WriteReq>,
    mut wake: WakeRx,
    stop: Arc<AtomicBool>,
    queue: Arc<CaptureQueue>,
    stats: Arc<Stats>,
) {
    let mut buf = [0u8; 8192];
    let mut reason: Option<String> = None;

    loop {
        if stop.load(Ordering::Acquire) {
            break;
        }
        if let Some(message) = drain_writes(&mut port, &write_rx, &queue, &stats) {
            reason = Some(message);
            break;
        }
        if stop.load(Ordering::Acquire) {
            break;
        }
        match read_or_wake(&mut port, &mut wake, &mut buf) {
            Ok(0) => {}
            Ok(n) => {
                let ts = stamp();
                stats.rx.fetch_add(n as u64, Ordering::Relaxed);
                stats.last_rx.store(ts.wall_ns, Ordering::Relaxed);
                queue.push(
                    CapturedChunk {
                        dir: Dir::Rx,
                        ts,
                        data: buf[..n].to_vec(),
                        source: None,
                    },
                    &stats,
                );
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => {
                reason = Some(format!("读取失败: {err}"));
                break;
            }
        }
    }

    if let Some(message) = &reason {
        stats.set_error(message.clone());
        warn!("{message}");
    }
    queue.finish(reason, stamp());
}

/// 独立写库线程：将串口线程送来的分片微批落入 SQLite，并按数据库分配的 ID 广播实时事件。
pub fn persist_loop(
    session_id: i64,
    db: Arc<Db>,
    live: tokio::sync::broadcast::Sender<LiveEvent>,
    queue: Arc<CaptureQueue>,
    stats: Arc<Stats>,
) {
    let mut rx_asm = LineAssembler::new(Dir::Rx);
    let mut tx_asm = LineAssembler::new(Dir::Tx);
    let mut last_drop_warn: Option<Instant> = None;
    let mut last_db_warn: Option<Instant> = None;
    let mut abort_shutdown_drain = false;

    loop {
        match queue.take_batch(BATCH_MAX_CHUNKS, BATCH_MAX_BYTES, BATCH_WINDOW) {
            BatchResult::Batch { items, dropped_gap } => {
                if abort_shutdown_drain {
                    continue;
                }
                if dropped_gap > 0 {
                    let gap_ts = items.first().map(|item| item.ts).unwrap_or_else(stamp);
                    flush_tail(&db, &live, session_id, &mut rx_asm, gap_ts);
                    flush_tail(&db, &live, session_id, &mut tx_asm, gap_ts);
                    if should_log(&mut last_drop_warn) {
                        warn!(
                            session_id,
                            dropped_chunks = stats.dropped_chunks.load(Ordering::Relaxed),
                            dropped_bytes = stats.dropped_bytes.load(Ordering::Relaxed),
                            "写库缓冲已满，已丢弃较旧未落库数据以保证串口不阻塞"
                        );
                    }
                }
                if !commit_batch_resilient(
                    session_id,
                    &db,
                    &live,
                    &queue,
                    items,
                    &mut rx_asm,
                    &mut tx_asm,
                    &mut last_db_warn,
                ) {
                    // 放弃本批落库时截断未完成的行，避免恢复后与更早数据拼错行。
                    let _ = rx_asm.flush_partial(0, 0);
                    let _ = tx_asm.flush_partial(0, 0);
                    if queue.is_finished() {
                        abort_shutdown_drain = true;
                    }
                }
            }
            BatchResult::Finished { reason, end_ts } => {
                flush_tail(&db, &live, session_id, &mut rx_asm, end_ts);
                flush_tail(&db, &live, session_id, &mut tx_asm, end_ts);
                if let Err(err) = db.end_session(session_id, end_ts) {
                    warn!(session_id, "结束会话失败: {err:#}");
                }
                let session = db.session(session_id).ok().flatten();
                let _ = live.send(LiveEvent::Session(Arc::new(SessionNote {
                    active: false,
                    session,
                    error: reason,
                })));
                break;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn commit_batch_resilient(
    session_id: i64,
    db: &Db,
    live: &tokio::sync::broadcast::Sender<LiveEvent>,
    queue: &CaptureQueue,
    items: Vec<CapturedChunk>,
    rx_asm: &mut LineAssembler,
    tx_asm: &mut LineAssembler,
    last_db_warn: &mut Option<Instant>,
) -> bool {
    let pending: Vec<PendingChunk<'_>> = items
        .iter()
        .map(|item| PendingChunk {
            dir: item.dir,
            ts: item.ts,
            data: &item.data,
            source: item.source.as_deref(),
        })
        .collect();
    let mut backoff = Duration::from_millis(50);
    for attempt in 0..8 {
        match db.commit_chunks(session_id, &pending, rx_asm, tx_asm) {
            Ok(committed) => {
                for (item, done) in items.into_iter().zip(committed) {
                    debug!(
                        session_id,
                        id = done.chunk_id,
                        n = item.data.len(),
                        dir = item.dir.as_str(),
                        "chunk"
                    );
                    let _ = live.send(LiveEvent::Chunk(Arc::new(ChunkMsg {
                        id: done.chunk_id,
                        session_id,
                        dir: item.dir,
                        ts_wall_ns: item.ts.wall_ns,
                        ts_mono_ns: item.ts.mono_ns,
                        data: Arc::from(item.data),
                        source: item.source.map(Arc::<str>::from),
                    })));
                    if !done.lines.is_empty() {
                        let _ = live.send(LiveEvent::Lines(Arc::new(LinesMsg {
                            session_id,
                            lines: done.lines,
                        })));
                    }
                }
                return true;
            }
            Err(err) => {
                if should_log(last_db_warn) {
                    warn!(
                        session_id,
                        attempt = attempt + 1,
                        "写入数据库失败，串口继续采集: {err:#}"
                    );
                }
                if queue.is_finished() && attempt >= 2 {
                    break;
                }
                std::thread::sleep(backoff);
                backoff = (backoff * 2).min(Duration::from_millis(500));
            }
        }
    }
    false
}

fn should_log(last: &mut Option<Instant>) -> bool {
    let now = Instant::now();
    match last {
        Some(prev) if now.duration_since(*prev) < WARN_INTERVAL => false,
        _ => {
            *last = Some(now);
            true
        }
    }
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
    queue: &CaptureQueue,
    stats: &Stats,
) -> Option<String> {
    loop {
        match write_rx.try_recv() {
            Ok(req) => {
                if let Err(err) = port.write_all(&req.data) {
                    return Some(format!("写入失败: {err}"));
                }
                let ts = stamp();
                stats.tx.fetch_add(req.data.len() as u64, Ordering::Relaxed);
                queue.push(
                    CapturedChunk {
                        dir: Dir::Tx,
                        ts,
                        data: req.data,
                        source: Some(req.source),
                    },
                    stats,
                );
            }
            Err(std::sync::mpsc::TryRecvError::Empty) => return None,
            Err(std::sync::mpsc::TryRecvError::Disconnected) => return Some("发送端已关闭".into()),
        }
    }
}

fn flush_tail(
    db: &Db,
    live: &tokio::sync::broadcast::Sender<LiveEvent>,
    session_id: i64,
    asm: &mut LineAssembler,
    ts: Stamp,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queue_drops_oldest_chunks_when_byte_cap_is_hit() {
        let queue = CaptureQueue::with_limits(10, 10);
        let stats = Stats::new();
        for (i, data) in [b"aaaa".as_slice(), b"bbbb".as_slice(), b"cccc".as_slice()]
            .into_iter()
            .enumerate()
        {
            queue.push(
                CapturedChunk {
                    dir: Dir::Rx,
                    ts: Stamp {
                        wall_ns: i as i64,
                        mono_ns: i as i64,
                    },
                    data: data.to_vec(),
                    source: None,
                },
                &stats,
            );
        }
        assert_eq!(stats.dropped_chunks.load(Ordering::Relaxed), 1);
        assert_eq!(stats.dropped_bytes.load(Ordering::Relaxed), 4);
        match queue.take_batch(10, 100, Duration::ZERO) {
            BatchResult::Batch { items, dropped_gap } => {
                assert_eq!(dropped_gap, 1);
                let got: Vec<&[u8]> = items.iter().map(|c| c.data.as_slice()).collect();
                assert_eq!(got, vec![b"bbbb".as_slice(), b"cccc".as_slice()]);
            }
            BatchResult::Finished { .. } => panic!("expected batch"),
        }
    }
}

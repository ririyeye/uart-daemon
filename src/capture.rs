use std::io::{self, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::raw::c_void;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::mpsc::Receiver;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serialport::{DataBits, FlowControl, Parity, SerialPort, StopBits, TTYPort};
use tracing::{debug, warn};

use crate::bus::{ChunkMsg, LinesMsg, LiveEvent, SessionNote};
use crate::config::PortConfig;
use crate::db::Db;
use crate::linebuf::{Dir, LineAssembler};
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

pub fn open_port(cfg: &PortConfig) -> Result<TTYPort, String> {
    cfg.validate()?;
    let data_bits = match cfg.data_bits {
        5 => DataBits::Five,
        6 => DataBits::Six,
        7 => DataBits::Seven,
        _ => DataBits::Eight,
    };
    let parity = match cfg.parity.as_str() {
        "odd" => Parity::Odd,
        "even" => Parity::Even,
        _ => Parity::None,
    };
    let stop_bits = if cfg.stop_bits == "2" {
        StopBits::Two
    } else {
        StopBits::One
    };
    let flow = match cfg.flow.as_str() {
        "hardware" => FlowControl::Hardware,
        "software" => FlowControl::Software,
        _ => FlowControl::None,
    };
    let mut port = serialport::new(&cfg.device, cfg.baud)
        .data_bits(data_bits)
        .parity(parity)
        .stop_bits(stop_bits)
        .flow_control(flow)
        .timeout(Duration::from_millis(400))
        .exclusive(cfg.exclusive)
        .dtr_on_open(cfg.dtr)
        .open_native()
        .map_err(|err| format_open_error(&cfg.device, &err))?;
    if let Err(err) = port.write_data_terminal_ready(cfg.dtr) {
        debug!(device = %cfg.device, "设置 DTR 失败: {err}");
    }
    if let Err(err) = port.write_request_to_send(cfg.rts) {
        debug!(device = %cfg.device, "设置 RTS 失败: {err}");
    }
    Ok(port)
}

pub fn io_loop(
    mut port: TTYPort,
    write_rx: Receiver<WriteReq>,
    wake: OwnedFd,
    stop: Arc<AtomicBool>,
    db: Arc<Db>,
    live: tokio::sync::broadcast::Sender<LiveEvent>,
    session_id: i64,
    stats: Arc<Stats>,
) {
    let uart_fd = port.as_raw_fd();
    let wake_fd = wake.as_raw_fd();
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
        let (uart_ev, wake_ev) = match poll_pair(uart_fd, wake_fd, 200) {
            Ok(events) => events,
            Err(err) => {
                reason = Some(format!("等待串口失败: {err}"));
                break;
            }
        };
        if wake_ev & libc::POLLIN != 0 {
            drain_fd(wake_fd);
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
        if uart_ev & libc::POLLIN != 0 {
            match read_fd(uart_fd, &mut buf) {
                Ok(0) => {
                    reason = Some("串口已关闭".into());
                    break;
                }
                Ok(n) => {
                    let ts = stamp();
                    if let Err(err) = record(
                        &db,
                        &live,
                        &stats,
                        session_id,
                        Dir::Rx,
                        ts,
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
        let hung = uart_ev & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0;
        if hung && uart_ev & libc::POLLIN == 0 {
            reason = Some("串口断开".into());
            break;
        }
        if wake_ev & (libc::POLLHUP | libc::POLLNVAL) != 0 {
            break;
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

pub fn wake_pipe() -> io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0; 2];
    let rc = unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    let read = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    let write = unsafe { OwnedFd::from_raw_fd(fds[1]) };
    Ok((read, write))
}

pub fn poke(fd: std::os::fd::RawFd) {
    let byte = [1u8];
    loop {
        let n = unsafe { libc::write(fd, byte.as_ptr() as *const c_void, 1) };
        if n < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
        }
        break;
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
    port: &mut TTYPort,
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
                if let Err(err) = write_all(port, &req.data) {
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

fn write_all(port: &mut TTYPort, mut data: &[u8]) -> io::Result<()> {
    while !data.is_empty() {
        match port.write(data) {
            Ok(0) => {
                return Err(io::Error::new(io::ErrorKind::WriteZero, "写入 0 字节"));
            }
            Ok(n) => data = &data[n..],
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

fn poll_pair(
    uart: std::os::fd::RawFd,
    wake: std::os::fd::RawFd,
    timeout_ms: i32,
) -> io::Result<(i16, i16)> {
    let mut fds = [
        libc::pollfd {
            fd: uart,
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: wake,
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    loop {
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, timeout_ms) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        return Ok((fds[0].revents, fds[1].revents));
    }
}

fn drain_fd(fd: std::os::fd::RawFd) {
    let mut buf = [0u8; 64];
    loop {
        let n = unsafe { libc::read(fd, buf.as_mut_ptr() as *mut c_void, buf.len()) };
        if n < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }
        if n == 0 {
            break;
        }
    }
}

fn read_fd(fd: std::os::fd::RawFd, buf: &mut [u8]) -> io::Result<usize> {
    loop {
        let n = unsafe { libc::read(fd, buf.as_mut_ptr() as *mut c_void, buf.len()) };
        if n < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        return Ok(n as usize);
    }
}

fn format_open_error(device: &str, err: &serialport::Error) -> String {
    let detail = err.description.clone();
    let kind = format!("{detail}").to_lowercase();
    if kind.contains("permission") || kind.contains("denied") || kind.contains("eacces") {
        format!("打开 {device} 失败，权限不足（可以把用户加入 dialout 组）: {detail}")
    } else if kind.contains("no such") || kind.contains("not found") || kind.contains("enoent") {
        format!("打开 {device} 失败，设备不存在: {detail}")
    } else if kind.contains("busy") || kind.contains("ebusy") {
        format!("打开 {device} 失败，设备正被占用: {detail}")
    } else {
        format!("打开 {device} 失败: {detail}")
    }
}

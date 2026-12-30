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
    app.slots().captures.push(Capture {
        session_id: 2,
        device: "test".into(),
        stop: Arc::new(AtomicBool::new(false)),
        write_tx,
        wake,
        io_join: Some(std::thread::spawn(move || {
            let _ = finished.recv();
        })),
        db_join: None,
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

#[cfg(unix)]
#[test]
fn serial_io_stays_responsive_while_db_writer_is_blocked() {
    let (mut master, slave) = serialport::TTYPort::pair().expect("pty");
    let path = slave.name().expect("slave path");
    drop(slave);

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
            exclusive: false,
        })
        .expect("打开采集串口");

    // 占住数据库写连接，模拟 SQLite 长时间清理/刷盘卡顿。
    let writer_guard = tmp.db.lock_writer_for_test();

    let rx_payload = b"rx-during-stall\n";
    let tx_payload = b"tx-during-stall\r";
    master.write_all(rx_payload).unwrap();
    app.write_if_current(tx_payload, "test", Some(session.id))
        .unwrap();

    // 在数据库写锁仍未释放的情况下，串口 TX 必须立刻发出并被对端收到。
    master.set_timeout(Duration::from_millis(100)).unwrap();
    let mut got = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline && !got.windows(tx_payload.len()).any(|w| w == tx_payload) {
        let mut buf = [0u8; 64];
        match master.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => got.extend_from_slice(&buf[..n]),
            Err(err) if err.kind() == std::io::ErrorKind::TimedOut => continue,
            Err(err) => panic!("read master: {err}"),
        }
    }
    assert!(
        got.windows(tx_payload.len()).any(|w| w == tx_payload),
        "DB 卡顿时串口 TX 未及时送出: {got:?}"
    );

    // 串口 RX 同样必须立刻被采集线程读走并计入实时统计（同时读连接不阻塞）。
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let status = app.status().unwrap();
        if status.rx_bytes >= rx_payload.len() as u64 && status.tx_bytes >= tx_payload.len() as u64
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "DB 卡顿时串口 RX/状态统计被阻塞: rx={} tx={}",
            status.rx_bytes,
            status.tx_bytes
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(tmp.db.lines_tail(session.id, 10).unwrap().is_empty());

    // 释放写锁后，缓冲里的 RX/TX 数据应完整落库，不丢字节。
    drop(writer_guard);
    let rx_line = wait_line(&tmp.db, session.id, "rx-during-stall");
    let tx_line = wait_line(&tmp.db, session.id, "tx-during-stall");
    assert_eq!(rx_line.dir, Dir::Rx);
    assert_eq!(tx_line.dir, Dir::Tx);

    app.close_if_current(Some(session.id)).unwrap();
    let ended = tmp.db.session(session.id).unwrap().unwrap();
    assert_eq!(ended.rx_bytes, rx_payload.len() as i64);
    assert_eq!(ended.tx_bytes, tx_payload.len() as i64);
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

#[cfg(unix)]
#[test]
fn two_ports_capture_and_write_concurrently_without_closing_each_other() {
    let (mut master_a, slave_a) = serialport::TTYPort::pair().expect("pty a");
    let path_a = slave_a.name().expect("slave a");
    drop(slave_a);
    let (mut master_b, slave_b) = serialport::TTYPort::pair().expect("pty b");
    let path_b = slave_b.name().expect("slave b");
    drop(slave_b);

    let tmp = temp_db();
    let app = App::new(Arc::clone(&tmp.db));
    let mk_cfg = |device: String, baud: u32| PortConfig {
        device,
        baud,
        data_bits: 8,
        parity: "none".into(),
        stop_bits: "1".into(),
        flow: "none".into(),
        dtr: false,
        rts: false,
        exclusive: false,
    };

    let sess_a = app.open(mk_cfg(path_a.clone(), 115200)).unwrap();
    let sess_b = app.open(mk_cfg(path_b.clone(), 921600)).unwrap();

    let status = app.status().unwrap();
    assert!(status.active);
    assert_eq!(status.sessions.len(), 2);
    assert!(status.sessions.iter().any(|s| s.session.id == sess_a.id));
    assert!(status.sessions.iter().any(|s| s.session.id == sess_b.id));

    // 两路同时接收，互不干扰。
    master_a.write_all(b"from-a\n").unwrap();
    master_b.write_all(b"from-b\n").unwrap();
    assert_eq!(wait_line(&tmp.db, sess_a.id, "from-a").dir, Dir::Rx);
    assert_eq!(wait_line(&tmp.db, sess_b.id, "from-b").dir, Dir::Rx);

    // backlog 按各自设备返回各自的活跃会话。
    let back_a = app
        .load_backlog(BacklogTarget::Device(path_a.clone()), 8192)
        .unwrap();
    let back_b = app
        .load_backlog(BacklogTarget::Device(path_b.clone()), 8192)
        .unwrap();
    assert_eq!(back_a.active_session_id, Some(sess_a.id));
    assert_eq!(back_b.active_session_id, Some(sess_b.id));

    // 多路打开时不指定目标禁止盲发；指定 device 或 session_id 定向写入。
    assert!(app.write(b"ambiguous\r", "test").is_err());
    app.write_target(b"to-a\r", "test", None, Some(&path_a))
        .unwrap();
    app.write_target(b"to-b\r", "test", Some(sess_b.id), None)
        .unwrap();
    assert_eq!(wait_line(&tmp.db, sess_a.id, "to-a").dir, Dir::Tx);
    assert_eq!(wait_line(&tmp.db, sess_b.id, "to-b").dir, Dir::Tx);

    // 重开 A 只替换 A，不影响 B。
    let sess_a2 = app.open(mk_cfg(path_a.clone(), 57600)).unwrap();
    assert_ne!(sess_a2.id, sess_a.id);
    let status = app.status().unwrap();
    assert_eq!(status.sessions.len(), 2);
    assert!(status.sessions.iter().any(|s| s.session.id == sess_a2.id));
    assert!(status.sessions.iter().any(|s| s.session.id == sess_b.id));

    // 关闭 A 后，B 继续采集；saved_port 仅保留 B 为 active。
    app.close_target(Some(sess_a2.id), None).unwrap();
    let status = app.status().unwrap();
    assert_eq!(status.sessions.len(), 1);
    assert_eq!(status.sessions[0].session.id, sess_b.id);
    master_b.write_all(b"still-alive-b\n").unwrap();
    assert_eq!(wait_line(&tmp.db, sess_b.id, "still-alive-b").dir, Dir::Rx);
    let saved_active = tmp.db.load_active_ports().unwrap();
    assert_eq!(saved_active.len(), 1);
    assert_eq!(saved_active[0].device, path_b);

    // shutdown 关闭 B 但保留其 active 标记供重启恢复。
    app.shutdown();
    assert!(!app.status().unwrap().active);
    let saved_after_shutdown = tmp.db.load_active_ports().unwrap();
    assert_eq!(saved_after_shutdown.len(), 1);
    assert_eq!(saved_after_shutdown[0].device, path_b);
}

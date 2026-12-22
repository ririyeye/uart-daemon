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

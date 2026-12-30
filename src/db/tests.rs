use super::prune::stored_bytes;
use super::schema::SCHEMA;
use super::*;
use crate::config::PortConfig;
use crate::linebuf::{Dir, LineAssembler};
use crate::timeutil::Stamp;

fn cfg() -> PortConfig {
    PortConfig {
        device: "/dev/ttyUSB0".into(),
        baud: 115200,
        data_bits: 8,
        parity: "none".into(),
        stop_bits: "1".into(),
        flow: "none".into(),
        dtr: false,
        rts: false,
        exclusive: true,
    }
}

fn stamp(wall: i64) -> Stamp {
    Stamp {
        wall_ns: wall,
        mono_ns: wall + 5,
    }
}

#[test]
fn lines_point_back_at_raw_bytes() {
    let tmp = temp_db();
    let session = tmp.db.insert_session(&cfg(), stamp(1_000)).unwrap();
    let mut asm = LineAssembler::new(Dir::Rx);
    let first = tmp
        .db
        .commit_chunk(session.id, Dir::Rx, stamp(100), b"hel", None, &mut asm)
        .unwrap();
    assert!(first.lines.is_empty());
    let second = tmp
        .db
        .commit_chunk(
            session.id,
            Dir::Rx,
            stamp(150),
            b"lo\n\xff\x00\n",
            None,
            &mut asm,
        )
        .unwrap();
    assert_eq!(second.lines.len(), 2);
    assert_eq!(second.lines[0].text, "hello");
    assert_eq!(second.lines[0].start_chunk_id, first.chunk_id);
    assert_eq!(second.lines[0].end_chunk_id, second.chunk_id);
    assert_eq!(second.lines[0].start_wall_ns, 100);
    assert_eq!(second.lines[0].end_wall_ns, 150);

    let span = tmp
        .db
        .chunks_span(session.id, first.chunk_id, second.chunk_id)
        .unwrap();
    let raw = reconstruct_line(&span, &second.lines[0]).unwrap();
    assert_eq!(raw, b"hello");
    let binary = reconstruct_line(&span, &second.lines[1]).unwrap();
    assert_eq!(binary, [0xff, 0x00]);
    assert_ne!(second.lines[1].text.as_bytes(), binary.as_slice());

    let hit = tmp.db.lines_overlapping(session.id, 150, 150, 10).unwrap();
    assert_eq!(hit.len(), 2);
    let miss = tmp.db.lines_overlapping(session.id, 151, 200, 10).unwrap();
    assert!(miss.is_empty());

    let stored = tmp.db.session(session.id).unwrap().unwrap();
    assert_eq!(
        stored.rx_bytes,
        (b"hel".len() + b"lo\n\xff\x00\n".len()) as i64
    );
    assert_eq!(stored.frame(), "8N1");
}

#[test]
fn tail_keeps_the_newest_bytes_and_the_offset() {
    let tmp = temp_db();
    let session = tmp.db.insert_session(&cfg(), stamp(1)).unwrap();
    let mut asm = LineAssembler::new(Dir::Rx);
    for i in 0..10 {
        let byte = vec![i as u8; 100];
        tmp.db
            .commit_chunk(session.id, Dir::Rx, stamp(1_000 + i), &byte, None, &mut asm)
            .unwrap();
    }
    let window = tmp.db.tail_chunks(session.id, 250).unwrap();
    assert!(window.truncated);
    assert_eq!(window.chunks.len(), 3);
    assert_eq!(window.base_offset, 700);
    assert_eq!(window.chunks[0].data[0], 7);
    assert_eq!(window.chunks[2].data[0], 9);

    let timed = tmp.db.chunks_time(session.id, 1_005, 1_006, 10).unwrap();
    assert_eq!(timed.len(), 2);
    assert_eq!(timed[0].ts_wall_ns, 1_005);
}

#[test]
fn remembers_last_port_and_pages_older_lines() {
    let tmp = temp_db();
    let mut older = cfg();
    older.baud = 9600;
    tmp.db.save_last_port(&older, stamp(10)).unwrap();
    let mut current = cfg();
    current.baud = 115200;
    tmp.db.save_last_port(&current, stamp(20)).unwrap();
    let loaded = tmp.db.load_last_port().unwrap().unwrap();
    assert_eq!(loaded.baud, 115200);
    assert_eq!(loaded.device, "/dev/ttyUSB0");

    let first = tmp.db.insert_session(&cfg(), stamp(1)).unwrap();
    let mut asm = LineAssembler::new(Dir::Rx);
    tmp.db
        .commit_chunk(first.id, Dir::Rx, stamp(1), b"old\n", None, &mut asm)
        .unwrap();
    let second = tmp.db.insert_session(&cfg(), stamp(2)).unwrap();
    let mut asm = LineAssembler::new(Dir::Rx);
    let committed = tmp
        .db
        .commit_chunk(second.id, Dir::Rx, stamp(2), b"new\n", None, &mut asm)
        .unwrap();
    let page = tmp
        .db
        .history_lines("/dev/ttyUSB0", None, Some(second.id), 10)
        .unwrap();
    assert_eq!(page.lines.len(), 1);
    assert_eq!(page.lines[0].text, "old");
    let all = tmp.db.history_lines("/dev/ttyUSB0", None, None, 1).unwrap();
    assert!(all.has_more);
    assert_eq!(all.lines[0].text, "new");
    let before = tmp
        .db
        .history_lines("/dev/ttyUSB0", Some(committed.lines[0].id), None, 10)
        .unwrap();
    assert_eq!(before.lines.len(), 1);
    assert_eq!(before.lines[0].text, "old");
    assert!(!before.has_more);
    assert_eq!(
        tmp.db
            .latest_session_for_device("ttyUSB0")
            .unwrap()
            .unwrap()
            .id,
        second.id
    );
    assert!(tmp
        .db
        .latest_session_for_device("/dev/ttyusb0")
        .unwrap()
        .is_none());
}

#[cfg(windows)]
#[test]
fn com_alias_history_spans_sessions_without_absorbing_unix_paths() {
    let tmp = temp_db();
    let mut cfg = cfg();
    let mut sessions = Vec::new();
    for device in [r"\\.\cOm10", "com10", "/dev/COM10", "COM100"] {
        cfg.device = device.into();
        let session = tmp.db.insert_session(&cfg, stamp(1)).unwrap();
        let mut rx = LineAssembler::new(Dir::Rx);
        tmp.db
            .commit_chunk(session.id, Dir::Rx, stamp(1), b"line\n", None, &mut rx)
            .unwrap();
        sessions.push(session.id);
    }
    for alias in ["COM10", r"\\.\COM10", "CoM10"] {
        let latest = tmp.db.latest_session_for_device(alias).unwrap().unwrap();
        assert_eq!(latest.id, sessions[1]);
        assert_eq!(latest.device, "COM10");
        let page = tmp.db.history_lines(alias, None, None, 10).unwrap();
        assert_eq!(
            page.lines
                .iter()
                .map(|line| line.session_id)
                .collect::<Vec<_>>(),
            sessions[..2]
        );
        let prior = tmp.db.prior_session_lines(alias, latest.id, 10).unwrap();
        assert_eq!(prior.lines.len(), 1);
        assert_eq!(prior.lines[0].session_id, sessions[0]);
    }
    let legacy = tmp
        .db
        .latest_session_for_device("/dev/COM10")
        .unwrap()
        .unwrap();
    assert_eq!(legacy.id, sessions[2]);
    assert_eq!(legacy.device, "/dev/COM10");
}

#[test]
fn cursors_cover_retained_rows_and_chunks_across_concurrent_appends() {
    let tmp = temp_db();
    let a = tmp.db.insert_session(&cfg(), stamp(1)).unwrap().id;
    let mut other = cfg();
    other.device = "/dev/ttyUSB1".into();
    let b = tmp.db.insert_session(&other, stamp(2)).unwrap().id;
    let mut rx = LineAssembler::new(Dir::Rx);
    let mut noise = LineAssembler::new(Dir::Rx);
    let mut ids = Vec::new();
    let mut chunks = Vec::new();
    let line = b"same\n";
    for i in 0..401 {
        if i % 17 == 0 {
            tmp.db
                .commit_chunk(b, Dir::Rx, stamp(i), line, None, &mut noise)
                .unwrap();
        }
        let c = tmp
            .db
            .commit_chunk(a, Dir::Rx, stamp(i), line, None, &mut rx)
            .unwrap();
        ids.push(c.lines[0].id);
        chunks.push(c.chunk_id);
    }
    let mut before = None;
    for (lo, hi) in [(201, 401), (1, 201), (0, 1)] {
        let page = tmp
            .db
            .history_lines(&cfg().device, before, None, 200)
            .unwrap();
        let session_page = tmp.db.session_lines_before(a, before, 200).unwrap();
        assert_eq!(page.lines, session_page.lines);
        assert_eq!(page.has_more, lo != 0);
        assert_eq!(session_page.has_more, page.has_more);
        assert_eq!(
            page.lines.iter().map(|l| l.id).collect::<Vec<_>>(),
            ids[lo..hi]
        );
        before = Some(page.lines[0].id);
        tmp.db
            .commit_chunk(a, Dir::Rx, stamp(500), line, None, &mut rx)
            .unwrap();
    }
    let window = tmp
        .db
        .chunks_before(a, Some(chunks[201]), 200 * line.len())
        .unwrap();
    assert_eq!(
        window.chunks.iter().map(|c| c.id).collect::<Vec<_>>(),
        chunks[1..201]
    );
    assert_eq!(window.base_offset, line.len() as u64);
    assert!(window.truncated);
    let first = tmp
        .db
        .chunks_before(a, Some(window.chunks[0].id), 100)
        .unwrap();
    assert_eq!(first.chunks.len(), 1);
    assert_eq!(first.chunks[0].id, chunks[0]);
    assert!(!first.truncated);
    assert!(tmp
        .db
        .prior_session_lines(&cfg().device, a, 200)
        .unwrap()
        .lines
        .is_empty());

    let oldest = tmp
        .db
        .history_lines_after(&cfg().device, None, None, 200)
        .unwrap();
    assert_eq!(
        oldest.lines.iter().map(|l| l.id).collect::<Vec<_>>(),
        ids[0..200]
    );
    assert!(!oldest.has_older);
    assert!(oldest.has_newer);
    let skipped = tmp
        .db
        .history_lines_skip(&cfg().device, None, 200, 200)
        .unwrap();
    assert_eq!(
        skipped.lines.iter().map(|l| l.id).collect::<Vec<_>>(),
        ids[200..400]
    );
    assert!(skipped.has_older);
    assert!(skipped.has_newer);
    let after = tmp.db.session_lines_after(a, Some(ids[199]), 50).unwrap();
    assert_eq!(
        after.lines.iter().map(|l| l.id).collect::<Vec<_>>(),
        ids[200..250]
    );
    assert_eq!(
        tmp.db.count_history_lines(&cfg().device, None).unwrap(),
        404
    );
    assert_eq!(
        tmp.db
            .count_history_lines_before(&cfg().device, None, ids[200])
            .unwrap(),
        200
    );
    let head = tmp.db.chunks_after(a, None, 200 * line.len()).unwrap();
    assert_eq!(
        head.chunks.iter().map(|c| c.id).collect::<Vec<_>>(),
        chunks[0..200]
    );
    assert!(!head.truncated);
    assert!(head.has_newer);
    let next = tmp
        .db
        .chunks_after(a, Some(head.chunks.last().unwrap().id), 200 * line.len())
        .unwrap();
    assert_eq!(next.chunks[0].id, chunks[200]);
    assert!(next.truncated);
}

#[test]
fn existing_database_starts_reclaiming_free_pages() {
    let path = std::env::temp_dir().join(format!(
        "uart-daemon-legacy-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&path);
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        conn.execute_batch("PRAGMA user_version = 2").unwrap();
    }
    let db = std::sync::Arc::new(Db::open_max(&path, MAX_DB_BYTES).unwrap());
    let tmp = TempDb {
        db,
        _files: TempDbFiles(path),
    };
    let conn = rusqlite::Connection::open(&tmp.db.path).unwrap();
    let mode: i64 = conn
        .query_row("PRAGMA auto_vacuum", [], |row| row.get(0))
        .unwrap();
    assert_eq!(mode, 2);
    let journal: String = conn
        .query_row("PRAGMA journal_mode", [], |row| row.get(0))
        .unwrap();
    assert_eq!(journal.to_lowercase(), "wal");
    let version: i64 = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .unwrap();
    assert_eq!(version, 5);
    let has_idx: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = 'idx_lines_start_chunk'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(has_idx, 1);
    let has_reg_tbl: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'reg_frames'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(has_reg_tbl, 1);
}

#[test]
fn migrate_v4_to_v5_marks_last_port_active_and_tracks_multi_port_state() {
    let path = std::env::temp_dir().join(format!(
        "uart-daemon-v4-to-v5-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&path);
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE saved_port (
                device          TEXT PRIMARY KEY,
                baud            INTEGER NOT NULL,
                data_bits       INTEGER NOT NULL,
                parity          TEXT    NOT NULL,
                stop_bits       TEXT    NOT NULL,
                flow            TEXT    NOT NULL,
                dtr             INTEGER NOT NULL,
                rts             INTEGER NOT NULL,
                is_last         INTEGER NOT NULL DEFAULT 0,
                updated_wall_ns INTEGER NOT NULL
            );
            INSERT INTO saved_port VALUES ('/dev/ttyUSB0', 115200, 8, 'none', '1', 'none', 0, 0, 1, 100);
            INSERT INTO saved_port VALUES ('/dev/ttyUSB1', 921600, 8, 'none', '1', 'none', 0, 0, 0, 50);
            PRAGMA user_version = 4;",
        )
        .unwrap();
    }
    let db = std::sync::Arc::new(Db::open_max(&path, MAX_DB_BYTES).unwrap());
    let tmp = TempDb {
        db,
        _files: TempDbFiles(path),
    };
    let active = tmp.db.load_active_ports().unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].device, "/dev/ttyUSB0");

    let mut usb1 = cfg();
    usb1.device = "/dev/ttyUSB1".into();
    usb1.baud = 921600;
    tmp.db.save_last_port(&usb1, stamp(200)).unwrap();
    let active = tmp.db.load_active_ports().unwrap();
    assert_eq!(
        active.iter().map(|p| p.device.as_str()).collect::<Vec<_>>(),
        vec!["/dev/ttyUSB0", "/dev/ttyUSB1"]
    );

    tmp.db.mark_port_closed("/dev/ttyUSB0").unwrap();
    let active = tmp.db.load_active_ports().unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].device, "/dev/ttyUSB1");

    tmp.db.mark_all_ports_closed().unwrap();
    assert!(tmp.db.load_active_ports().unwrap().is_empty());
}

#[test]
fn commit_chunks_batches_mixed_directions_and_rolls_back_asm_on_error() {
    let tmp = temp_db();
    let session = tmp.db.insert_session(&cfg(), stamp(1)).unwrap();
    let mut rx_asm = LineAssembler::new(Dir::Rx);
    let mut tx_asm = LineAssembler::new(Dir::Tx);
    let batch = [
        PendingChunk {
            dir: Dir::Rx,
            ts: stamp(10),
            data: b"hel",
            source: None,
        },
        PendingChunk {
            dir: Dir::Tx,
            ts: stamp(11),
            data: b"cmd\r",
            source: Some("llm"),
        },
        PendingChunk {
            dir: Dir::Rx,
            ts: stamp(12),
            data: b"lo\npart",
            source: None,
        },
    ];
    let committed = tmp
        .db
        .commit_chunks(session.id, &batch, &mut rx_asm, &mut tx_asm)
        .unwrap();
    assert_eq!(committed.len(), 3);
    assert!(committed[0].lines.is_empty());
    assert_eq!(committed[1].lines[0].text, "cmd");
    assert_eq!(committed[1].lines[0].dir, Dir::Tx);
    assert_eq!(committed[2].lines[0].text, "hello");
    assert_eq!(committed[2].lines[0].start_chunk_id, committed[0].chunk_id);
    assert_eq!(committed[2].lines[0].end_chunk_id, committed[2].chunk_id);

    let stored = tmp.db.session(session.id).unwrap().unwrap();
    assert_eq!(stored.rx_bytes, (b"hel".len() + b"lo\npart".len()) as i64);
    assert_eq!(stored.tx_bytes, b"cmd\r".len() as i64);

    // 事务失败（无效 session_id 触发外键失败）不得污染尚未结束的 rx_asm 状态。
    let bad = [PendingChunk {
        dir: Dir::Rx,
        ts: stamp(13),
        data: b"-bad\n",
        source: None,
    }];
    assert!(tmp
        .db
        .commit_chunks(session.id + 999, &bad, &mut rx_asm, &mut tx_asm)
        .is_err());

    let follow = [PendingChunk {
        dir: Dir::Rx,
        ts: stamp(14),
        data: b"-ok\n",
        source: None,
    }];
    let committed2 = tmp
        .db
        .commit_chunks(session.id, &follow, &mut rx_asm, &mut tx_asm)
        .unwrap();
    assert_eq!(committed2[0].lines[0].text, "part-ok");
    assert_eq!(committed2[0].lines[0].start_chunk_id, committed[2].chunk_id);
}

#[test]
fn reader_pool_allows_parallel_reads_while_a_reader_is_held() {
    let tmp = temp_db();
    let session = tmp.db.insert_session(&cfg(), stamp(1)).unwrap();
    let mut asm = LineAssembler::new(Dir::Rx);
    tmp.db
        .commit_chunk(session.id, Dir::Rx, stamp(2), b"ok\n", None, &mut asm)
        .unwrap();

    // 占住一个读连接，验证另一个线程的读查询不会被单读锁阻塞。
    let _held = tmp.db.reader();
    let db2 = std::sync::Arc::clone(&tmp.db);
    let sid = session.id;
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let lines = db2.lines_tail(sid, 10).unwrap();
        let _ = tx.send(lines);
    });
    let lines = rx
        .recv_timeout(std::time::Duration::from_secs(2))
        .expect("并发读连接被阻塞");
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].text, "ok");
}

#[test]
fn drops_oldest_records_when_the_database_reaches_the_cap() {
    let max_bytes = 256 * 1024;
    let prune_bytes = 64 * 1024;
    let tmp = temp_db_limited(max_bytes, prune_bytes);
    let old = tmp.db.insert_session(&cfg(), stamp(1)).unwrap();
    let mut old_asm = LineAssembler::new(Dir::Rx);
    tmp.db
        .commit_chunk(old.id, Dir::Rx, stamp(1), b"OLD-LINE\n", None, &mut old_asm)
        .unwrap();
    tmp.db.end_session(old.id, stamp(2)).unwrap();

    let session = tmp.db.insert_session(&cfg(), stamp(10)).unwrap();
    let mut asm = LineAssembler::new(Dir::Rx);
    let partial = tmp
        .db
        .commit_chunk(session.id, Dir::Rx, stamp(10), b"partial", None, &mut asm)
        .unwrap();
    tmp.db
        .commit_chunk(session.id, Dir::Rx, stamp(11), b"-line\n", None, &mut asm)
        .unwrap();
    let mut blob = vec![b'x'; 16 * 1024 - 1];
    blob.push(b'\n');
    for i in 0..40 {
        tmp.db
            .commit_chunk(session.id, Dir::Rx, stamp(100 + i), &blob, None, &mut asm)
            .unwrap();
    }
    let newest = tmp
        .db
        .commit_chunk(
            session.id,
            Dir::Rx,
            stamp(10_000),
            b"NEW-LINE\n",
            None,
            &mut asm,
        )
        .unwrap();

    assert!(tmp.db.session(old.id).unwrap().is_none());
    assert!(tmp.db.session(session.id).unwrap().is_some());
    assert!(tmp
        .db
        .chunks_span(session.id, partial.chunk_id, partial.chunk_id)
        .unwrap()
        .is_empty());
    let kept = tmp
        .db
        .chunks_span(session.id, newest.chunk_id, newest.chunk_id)
        .unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].data, b"NEW-LINE\n");
    let lines = tmp.db.all_lines(session.id).unwrap();
    assert!(lines.iter().all(|line| line.text != "partial-line"));
    assert!(lines.iter().any(|line| line.text == "NEW-LINE"));

    let size = stored_bytes(&tmp.db.path);
    assert!(
        size <= max_bytes + 256 * 1024,
        "数据库大小 {size} 超过上限 {max_bytes}"
    );

    let conn = rusqlite::Connection::open(&tmp.db.path).unwrap();
    let mode: i64 = conn
        .query_row("PRAGMA auto_vacuum", [], |row| row.get(0))
        .unwrap();
    assert_eq!(mode, 2);
    // max_page_count 只对写入连接生效，这里看主库实际页数。
    let page_count: i64 = conn
        .query_row("PRAGMA page_count", [], |row| row.get(0))
        .unwrap();
    let page_size: i64 = conn
        .query_row("PRAGMA page_size", [], |row| row.get(0))
        .unwrap();
    assert!(
        page_count as u64 * page_size as u64 <= max_bytes,
        "page_count={page_count} page_size={page_size}"
    );
}

#[test]
fn default_cap_prunes_about_500mb() {
    assert_eq!(prune_bytes_for(MAX_DB_BYTES), PRUNE_BYTES);
    assert_eq!(prune_bytes_for(8 * 1024 * 1024 * 1024), 1000 * 1024 * 1024);
    let small = prune_bytes_for(64 * 1024);
    assert!(small > 0 && small < 64 * 1024);
}

#[test]
fn open_max_uses_the_requested_cap() {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!("uart-daemon-max-{}-{n}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let db = Db::open_max(&path, 2 * 1024 * 1024).unwrap();
    assert_eq!(db.max_bytes(), 2 * 1024 * 1024);
    assert_eq!(db.prune_bytes(), prune_bytes_for(2 * 1024 * 1024));
    drop(db);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(super::prune::sidecar(&path, "-wal"));
    let _ = std::fs::remove_file(super::prune::sidecar(&path, "-shm"));
}

fn encode_reg_keyframe(
    seq: u32,
    ts_bb_us: u64,
    fsm_user: u8,
    fsm_dir: u8,
    words: &[u32; REG_TOTAL_WORDS],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(REG_TRACE_HDR_LEN + REG_TOTAL_WORDS * 4);
    out.extend_from_slice(&REG_TRACE_MAGIC.to_le_bytes());
    out.push(REG_TRACE_VERSION);
    out.push(REG_TRACE_FLAG_KEYFRAME);
    out.push(fsm_user);
    out.push(fsm_dir);
    out.extend_from_slice(&ts_bb_us.to_le_bytes());
    out.extend_from_slice(&seq.to_le_bytes());
    out.extend_from_slice(&0xFFFFu16.to_le_bytes()); // page_mask
    out.extend_from_slice(&0xFFFFu16.to_le_bytes()); // dirty_page_mask
    out.extend_from_slice(&(REG_TOTAL_WORDS as u16).to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes()); // drop_cnt
    out.extend_from_slice(&((REG_TOTAL_WORDS * 4) as u32).to_le_bytes());
    for w in words {
        out.extend_from_slice(&w.to_le_bytes());
    }
    out
}

fn encode_reg_delta(
    seq: u32,
    ts_bb_us: u64,
    fsm_user: u8,
    fsm_dir: u8,
    changes: &[(u16, u32)],
) -> Vec<u8> {
    let mut dirty_mask = 0u16;
    for &(idx, _) in changes {
        dirty_mask |= 1u16 << (idx as usize / REG_WORDS_PER_PAGE);
    }
    let payload_len = (changes.len() * 6) as u32;
    let mut out = Vec::with_capacity(REG_TRACE_HDR_LEN + payload_len as usize);
    out.extend_from_slice(&REG_TRACE_MAGIC.to_le_bytes());
    out.push(REG_TRACE_VERSION);
    out.push(REG_TRACE_FLAG_TRSWT);
    out.push(fsm_user);
    out.push(fsm_dir);
    out.extend_from_slice(&ts_bb_us.to_le_bytes());
    out.extend_from_slice(&seq.to_le_bytes());
    out.extend_from_slice(&0xFFFFu16.to_le_bytes());
    out.extend_from_slice(&dirty_mask.to_le_bytes());
    out.extend_from_slice(&(changes.len() as u16).to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&payload_len.to_le_bytes());
    for &(idx, val) in changes {
        out.extend_from_slice(&idx.to_le_bytes());
        out.extend_from_slice(&val.to_le_bytes());
    }
    out
}

#[test]
fn reg_trace_ingest_reconstruct_diff_and_history() {
    let tmp = temp_db();
    let sess = tmp
        .db
        .insert_reg_session(
            &RegSessionInput {
                device_mac: "66000000".into(),
                device_path: "usb:0".into(),
                role: "ap".into(),
                page_mask: 0xFFFF,
            },
            stamp(1_000_000_000),
        )
        .unwrap();

    let mut base = [0u32; REG_TOTAL_WORDS];
    for (i, slot) in base.iter_mut().enumerate() {
        *slot = 0x1000_0000 + i as u32;
    }

    let mut batch = Vec::new();
    batch.extend_from_slice(&encode_reg_keyframe(0, 10_000, 1, 2, &base));
    // page 8 offset 0x00 -> word_idx 512 (0x800), page 14 offset 0x6C -> word_idx 923 (0xE6C)
    batch.extend_from_slice(&encode_reg_delta(
        1,
        11_000,
        2,
        3,
        &[(512, 0xDEAD_BEEF), (923, 0x0012_0000)],
    ));
    batch.extend_from_slice(&encode_reg_delta(
        2,
        12_500,
        0,
        1,
        &[(923, 0x0023_0000), (1023, 0xCAFE_BABE)],
    ));

    let res = tmp
        .db
        .ingest_reg_batch(sess.id, &batch, stamp(2_000_000_000))
        .unwrap();
    assert_eq!(res.inserted, 3);
    assert_eq!(res.keyframes, 1);

    let frames = tmp
        .db
        .query_reg_frames(&RegFrameFilter {
            session_id: sess.id,
            limit: 10,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(frames.len(), 3);
    assert_eq!(frames[0].keyframe_id, frames[0].id);
    assert_eq!(frames[1].keyframe_id, frames[0].id);
    assert_eq!(frames[2].keyframe_id, frames[0].id);
    // 批内按 ts_bb_us 反推精确墙上时间：frame[2] 在 2_000_000_000, frame[0] 早 2500us
    assert_eq!(frames[2].ts_wall_ns, 2_000_000_000);
    assert_eq!(frames[1].ts_wall_ns, 2_000_000_000 - 1_500_000);
    assert_eq!(frames[0].ts_wall_ns, 2_000_000_000 - 2_500_000);

    // 还原第 2 帧快照
    let snap = tmp
        .db
        .reconstruct_reg_snapshot(sess.id, RegSnapshotSelector::FrameId(frames[2].id))
        .unwrap()
        .unwrap();
    assert_eq!(snap.replayed_frames, 3);
    assert_eq!(snap.valid_page_mask, 0xFFFF);
    assert_eq!(snap.words[0], 0x1000_0000);
    assert_eq!(snap.words[512], 0xDEAD_BEEF);
    assert_eq!(snap.words[923], 0x0023_0000);
    assert_eq!(snap.words[1023], 0xCAFE_BABE);

    // 按时间戳查询还原第 1 帧快照
    let snap_t1 = tmp
        .db
        .reconstruct_reg_snapshot(
            sess.id,
            RegSnapshotSelector::WallNs(frames[1].ts_wall_ns + 500),
        )
        .unwrap()
        .unwrap();
    assert_eq!(snap_t1.frame.id, frames[1].id);
    assert_eq!(snap_t1.words[923], 0x0012_0000);
    assert_eq!(snap_t1.words[1023], 0x1000_0000 + 1023);

    // 对比帧 0 和帧 2
    let diff = tmp
        .db
        .diff_reg_snapshots(
            sess.id,
            RegSnapshotSelector::FrameId(frames[0].id),
            RegSnapshotSelector::FrameId(frames[2].id),
            None,
        )
        .unwrap()
        .unwrap();
    assert_eq!(diff.entries.len(), 3);
    assert_eq!(diff.entries[0].addr, BB_REG_BASE + 0x800);
    assert_eq!(diff.entries[1].addr, BB_REG_BASE + 0xE6C);
    assert_eq!(diff.entries[2].addr, BB_REG_BASE + 0xFFC);

    // 追踪单寄存器 0xE6C (word_idx=923)
    let hist = tmp
        .db
        .query_reg_history(sess.id, 923, None, None, 100)
        .unwrap();
    assert_eq!(hist.len(), 3);
    assert_eq!(hist[0].value, 0x1000_0000 + 923);
    assert_eq!(hist[1].value, 0x0012_0000);
    assert_eq!(hist[2].value, 0x0023_0000);
}

#[test]
fn reg_trace_pruning_keeps_keyframe_integrity_at_cap() {
    let max_bytes = 256 * 1024;
    let prune_bytes = 64 * 1024;
    let tmp = temp_db_limited(max_bytes, prune_bytes);

    let sess = tmp
        .db
        .insert_reg_session(
            &RegSessionInput {
                device_mac: "66000001".into(),
                device_path: "usb:0".into(),
                role: "dev".into(),
                page_mask: 0xFFFF,
            },
            stamp(100),
        )
        .unwrap();

    // 连续写入 90 组（每组 1 个 4KB Keyframe + 2 个 Delta），超过 256KB 上限触发自动淘汰
    let mut seq = 0u32;
    for round in 0u32..90 {
        let mut words = [round; REG_TOTAL_WORDS];
        words[512] = 0xAA00_0000 | round;
        let mut batch = Vec::new();
        batch.extend_from_slice(&encode_reg_keyframe(
            seq,
            (round as u64) * 10_000,
            0,
            1,
            &words,
        ));
        seq += 1;
        batch.extend_from_slice(&encode_reg_delta(
            seq,
            (round as u64) * 10_000 + 1000,
            1,
            2,
            &[(512, 0xBB00_0000 | round)],
        ));
        seq += 1;
        batch.extend_from_slice(&encode_reg_delta(
            seq,
            (round as u64) * 10_000 + 2000,
            2,
            3,
            &[(923, 0xCC00_0000 | round)],
        ));
        seq += 1;
        tmp.db
            .ingest_reg_batch(sess.id, &batch, stamp(10_000 + (round as i64) * 1000))
            .unwrap();
    }

    // 确认最早一批已被淘汰，且剩下的最早一帧必定是 Keyframe（没有孤儿 Delta）
    let remaining = tmp
        .db
        .query_reg_frames(&RegFrameFilter {
            session_id: sess.id,
            after_id: Some(0),
            limit: 500,
            ..Default::default()
        })
        .unwrap();
    assert!(!remaining.is_empty());
    assert!(remaining[0].seq > 0, "旧寄存器帧应当已触发淘汰");
    assert!(
        remaining[0].is_keyframe,
        "淘汰后幸存的最早帧必须是 Keyframe，不能留下孤儿 Delta"
    );

    // 最新帧必须能完整还原
    let latest = tmp
        .db
        .reconstruct_reg_snapshot(sess.id, RegSnapshotSelector::Latest)
        .unwrap()
        .unwrap();
    assert_eq!(latest.words[512], 0xBB00_0000 | 89);
    assert_eq!(latest.words[923], 0xCC00_0000 | 89);
}

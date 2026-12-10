//! SQLite 是事后还原的依据。顺序以 `id` 为准。
//!
//! - `chunks`：一次 `read` / `write` 的原始字节。时间是用户态拿到这一批字节的时刻，
//!   不是每个 bit 的线路时间。`ts_wall_ns` 给人看，`ts_mono_ns` 量间隔。
//! - `lines`：从 chunk 切出来的文本索引。`text` 是有损 UTF-8。
//!   内容字节是 `[start_off, end_off)`，不含换行；`break_*` 指向 `\n` 或 `\r`。
//!   同一行可以跨多个 chunk。用 [`reconstruct_line`] 能把原文切回来。

use std::path::Path;
use std::sync::{Mutex, MutexGuard};

use anyhow::Context;
use rusqlite::{params, Connection, OptionalExtension, Transaction};

use crate::config::PortConfig;
use crate::linebuf::{Dir, FinishedLine};
use crate::timeutil::Stamp;

const CHUNK_COLS: &str = "id, session_id, dir, ts_wall_ns, ts_mono_ns, data, source";
const LINE_COLS: &str =
    "id, session_id, dir, start_wall_ns, end_wall_ns, start_mono_ns, end_mono_ns, \
     start_chunk_id, end_chunk_id, start_off, end_off, break_chunk_id, break_off, broken, text";
const SESSION_COLS: &str = "id, device, baud, data_bits, parity, stop_bits, flow, dtr, rts, \
     started_wall_ns, started_mono_ns, ended_wall_ns, ended_mono_ns, rx_bytes, tx_bytes";

pub const DEFAULT_TAIL_BYTES: usize = 256 * 1024;
pub const MAX_TAIL_BYTES: usize = 2 * 1024 * 1024;
pub const TAIL_LINES: usize = 800;

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS sessions (
    id              INTEGER PRIMARY KEY,
    device          TEXT    NOT NULL,
    baud            INTEGER NOT NULL,
    data_bits       INTEGER NOT NULL,
    parity          TEXT    NOT NULL,
    stop_bits       TEXT    NOT NULL,
    flow            TEXT    NOT NULL,
    dtr             INTEGER NOT NULL,
    rts             INTEGER NOT NULL,
    started_wall_ns INTEGER NOT NULL,
    started_mono_ns INTEGER NOT NULL,
    ended_wall_ns   INTEGER,
    ended_mono_ns   INTEGER,
    rx_bytes        INTEGER NOT NULL DEFAULT 0,
    tx_bytes        INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS chunks (
    id           INTEGER PRIMARY KEY,
    session_id   INTEGER NOT NULL REFERENCES sessions(id),
    dir          INTEGER NOT NULL CHECK (dir IN (0, 1)),
    ts_wall_ns   INTEGER NOT NULL,
    ts_mono_ns   INTEGER NOT NULL,
    data         BLOB    NOT NULL,
    source       TEXT
);
CREATE INDEX IF NOT EXISTS idx_chunks_session ON chunks(session_id, id);
CREATE INDEX IF NOT EXISTS idx_chunks_time ON chunks(session_id, ts_wall_ns);

CREATE TABLE IF NOT EXISTS lines (
    id              INTEGER PRIMARY KEY,
    session_id      INTEGER NOT NULL REFERENCES sessions(id),
    dir             INTEGER NOT NULL CHECK (dir IN (0, 1)),
    start_wall_ns   INTEGER NOT NULL,
    end_wall_ns     INTEGER NOT NULL,
    start_mono_ns   INTEGER NOT NULL,
    end_mono_ns     INTEGER NOT NULL,
    start_chunk_id  INTEGER NOT NULL REFERENCES chunks(id),
    end_chunk_id    INTEGER NOT NULL REFERENCES chunks(id),
    start_off       INTEGER NOT NULL,
    end_off         INTEGER NOT NULL,
    break_chunk_id  INTEGER REFERENCES chunks(id),
    break_off       INTEGER,
    broken          INTEGER NOT NULL,
    text            TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_lines_session ON lines(session_id, id);
CREATE INDEX IF NOT EXISTS idx_lines_time ON lines(session_id, start_wall_ns, end_wall_ns);
"#;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionRow {
    pub id: i64,
    pub device: String,
    pub baud: i64,
    pub data_bits: i64,
    pub parity: String,
    pub stop_bits: String,
    pub flow: String,
    pub dtr: bool,
    pub rts: bool,
    pub started_wall_ns: i64,
    pub started_mono_ns: i64,
    pub ended_wall_ns: Option<i64>,
    pub ended_mono_ns: Option<i64>,
    pub rx_bytes: i64,
    pub tx_bytes: i64,
}

impl SessionRow {
    pub fn frame(&self) -> String {
        frame_label(self.data_bits, &self.parity, &self.stop_bits)
    }
}

pub fn frame_label(data_bits: i64, parity: &str, stop_bits: &str) -> String {
    let parity = match parity {
        "none" => "N",
        "odd" => "O",
        "even" => "E",
        other => other,
    };
    format!("{data_bits}{parity}{stop_bits}")
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChunkRow {
    pub id: i64,
    pub session_id: i64,
    pub dir: Dir,
    pub ts_wall_ns: i64,
    pub ts_mono_ns: i64,
    pub data: Vec<u8>,
    pub source: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LineRow {
    pub id: i64,
    pub session_id: i64,
    pub dir: Dir,
    pub text: String,
    pub start_wall_ns: i64,
    pub end_wall_ns: i64,
    pub start_mono_ns: i64,
    pub end_mono_ns: i64,
    pub start_chunk_id: i64,
    pub end_chunk_id: i64,
    pub start_off: i64,
    pub end_off: i64,
    pub break_chunk_id: Option<i64>,
    pub break_off: Option<i64>,
    pub broken: bool,
}

pub struct Committed {
    pub chunk_id: i64,
    pub lines: Vec<LineRow>,
}

pub struct ChunkWindow {
    pub chunks: Vec<ChunkRow>,
    pub base_offset: u64,
    pub truncated: bool,
}

pub struct Db {
    writer: Mutex<Connection>,
    reader: Mutex<Connection>,
}

impl Db {
    pub fn open(path: &Path) -> anyhow::Result<Self> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)
                    .with_context(|| format!("创建数据库目录失败: {}", parent.display()))?;
            }
        }
        let writer = Connection::open(path)
            .with_context(|| format!("打开数据库失败: {}", path.display()))?;
        tune(&writer, true)?;
        let version: i64 = writer
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .context("读取数据库版本失败")?;
        if version == 0 {
            writer.execute_batch(SCHEMA).context("创建数据库表失败")?;
            writer
                .execute_batch("PRAGMA user_version = 1")
                .context("写入数据库版本失败")?;
        } else if version != 1 {
            anyhow::bail!("数据库版本 {version} 与当前程序不兼容: {}", path.display());
        }
        let reader = Connection::open(path)
            .with_context(|| format!("打开数据库失败: {}", path.display()))?;
        tune(&reader, false)?;
        Ok(Self {
            writer: Mutex::new(writer),
            reader: Mutex::new(reader),
        })
    }

    pub fn insert_session(&self, cfg: &PortConfig, ts: Stamp) -> anyhow::Result<SessionRow> {
        let conn = self.writer();
        conn.execute(
            "INSERT INTO sessions (
                device, baud, data_bits, parity, stop_bits, flow, dtr, rts,
                started_wall_ns, started_mono_ns, rx_bytes, tx_bytes
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 0, 0)",
            params![
                cfg.device,
                cfg.baud as i64,
                cfg.data_bits as i64,
                cfg.parity,
                cfg.stop_bits,
                cfg.flow,
                cfg.dtr as i64,
                cfg.rts as i64,
                ts.wall_ns,
                ts.mono_ns,
            ],
        )?;
        let id = conn.last_insert_rowid();
        Ok(SessionRow {
            id,
            device: cfg.device.clone(),
            baud: cfg.baud as i64,
            data_bits: cfg.data_bits as i64,
            parity: cfg.parity.clone(),
            stop_bits: cfg.stop_bits.clone(),
            flow: cfg.flow.clone(),
            dtr: cfg.dtr,
            rts: cfg.rts,
            started_wall_ns: ts.wall_ns,
            started_mono_ns: ts.mono_ns,
            ended_wall_ns: None,
            ended_mono_ns: None,
            rx_bytes: 0,
            tx_bytes: 0,
        })
    }

    pub fn end_session(&self, id: i64, ts: Stamp) -> anyhow::Result<()> {
        self.writer().execute(
            "UPDATE sessions
             SET ended_wall_ns = ?1, ended_mono_ns = ?2
             WHERE id = ?3 AND ended_wall_ns IS NULL",
            params![ts.wall_ns, ts.mono_ns, id],
        )?;
        Ok(())
    }

    pub fn session(&self, id: i64) -> anyhow::Result<Option<SessionRow>> {
        let conn = self.reader();
        let sql = format!("SELECT {SESSION_COLS} FROM sessions WHERE id = ?1");
        conn.query_row(&sql, params![id], map_session)
            .optional()
            .map_err(Into::into)
    }

    pub fn latest_id(&self) -> anyhow::Result<Option<i64>> {
        self.reader()
            .query_row(
                "SELECT id FROM sessions ORDER BY id DESC LIMIT 1",
                [],
                |row| row.get(0),
            )
            .optional()
            .map_err(Into::into)
    }

    pub fn list_sessions(&self, limit: usize) -> anyhow::Result<Vec<SessionRow>> {
        let conn = self.reader();
        let sql = format!("SELECT {SESSION_COLS} FROM sessions ORDER BY id DESC LIMIT ?1");
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(params![limit as i64], map_session)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }

    pub fn commit_chunk(
        &self,
        session_id: i64,
        dir: Dir,
        ts: Stamp,
        data: &[u8],
        source: Option<&str>,
        asm: &mut crate::linebuf::LineAssembler,
    ) -> anyhow::Result<Committed> {
        if data.is_empty() {
            anyhow::bail!("空数据不入库");
        }
        let mut conn = self.writer();
        let tx = conn.transaction()?;
        tx.execute(
            "INSERT INTO chunks (session_id, dir, ts_wall_ns, ts_mono_ns, data, source)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                session_id,
                dir.as_i64(),
                ts.wall_ns,
                ts.mono_ns,
                data,
                source,
            ],
        )?;
        let chunk_id = tx.last_insert_rowid();
        let finished = asm.push_chunk(chunk_id, ts.wall_ns, ts.mono_ns, data);
        let mut lines = Vec::with_capacity(finished.len());
        for line in &finished {
            lines.push(insert_line(&tx, session_id, line)?);
        }
        match dir {
            Dir::Rx => {
                tx.execute(
                    "UPDATE sessions SET rx_bytes = rx_bytes + ?1 WHERE id = ?2",
                    params![data.len() as i64, session_id],
                )?;
            }
            Dir::Tx => {
                tx.execute(
                    "UPDATE sessions SET tx_bytes = tx_bytes + ?1 WHERE id = ?2",
                    params![data.len() as i64, session_id],
                )?;
            }
        }
        tx.commit()?;
        Ok(Committed { chunk_id, lines })
    }

    pub fn insert_lines(
        &self,
        session_id: i64,
        finished: &[FinishedLine],
    ) -> anyhow::Result<Vec<LineRow>> {
        if finished.is_empty() {
            return Ok(Vec::new());
        }
        let mut conn = self.writer();
        let tx = conn.transaction()?;
        let mut lines = Vec::with_capacity(finished.len());
        for line in finished {
            lines.push(insert_line(&tx, session_id, line)?);
        }
        tx.commit()?;
        Ok(lines)
    }

    pub fn tail_chunks(&self, session_id: i64, max_bytes: usize) -> anyhow::Result<ChunkWindow> {
        let max_bytes = max_bytes.max(1) as i64;
        let conn = self.reader();
        let (first_id, truncated) = {
            let mut stmt = conn.prepare(
                "SELECT id, LENGTH(data) FROM chunks WHERE session_id = ?1 ORDER BY id DESC",
            )?;
            let mut rows = stmt.query(params![session_id])?;
            let mut chosen: Vec<i64> = Vec::new();
            let mut total = 0i64;
            let mut truncated = false;
            loop {
                let Some(row) = rows.next()? else {
                    break;
                };
                let id: i64 = row.get(0)?;
                let len: i64 = row.get(1)?;
                if !chosen.is_empty() && total >= max_bytes {
                    truncated = true;
                    break;
                }
                chosen.push(id);
                total += len;
            }
            (chosen.last().copied(), truncated)
        };
        let Some(first_id) = first_id else {
            return Ok(ChunkWindow {
                chunks: Vec::new(),
                base_offset: 0,
                truncated: false,
            });
        };
        let base_offset: i64 = conn.query_row(
            "SELECT COALESCE(SUM(LENGTH(data)), 0)
             FROM chunks WHERE session_id = ?1 AND id < ?2",
            params![session_id, first_id],
            |row| row.get(0),
        )?;
        let sql = format!(
            "SELECT {CHUNK_COLS} FROM chunks
             WHERE session_id = ?1 AND id >= ?2 ORDER BY id"
        );
        let mut stmt = conn.prepare(&sql)?;
        let chunks = stmt
            .query_map(params![session_id, first_id], map_chunk)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(ChunkWindow {
            chunks,
            base_offset: base_offset.max(0) as u64,
            truncated,
        })
    }

    // 测试和按偏移还原原文会用到。
    #[allow(dead_code)]
    pub fn chunks_span(
        &self,
        session_id: i64,
        start_id: i64,
        end_id: i64,
    ) -> anyhow::Result<Vec<ChunkRow>> {
        let conn = self.reader();
        let sql = format!(
            "SELECT {CHUNK_COLS} FROM chunks
             WHERE session_id = ?1 AND id >= ?2 AND id <= ?3 ORDER BY id"
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(params![session_id, start_id, end_id], map_chunk)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }

    pub fn chunks_time(
        &self,
        session_id: i64,
        from_ns: i64,
        to_ns: i64,
        limit: usize,
    ) -> anyhow::Result<Vec<ChunkRow>> {
        let conn = self.reader();
        let sql = format!(
            "SELECT {CHUNK_COLS} FROM chunks
             WHERE session_id = ?1 AND ts_wall_ns >= ?2 AND ts_wall_ns <= ?3
             ORDER BY id LIMIT ?4"
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(params![session_id, from_ns, to_ns, limit as i64], map_chunk)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }

    pub fn lines_tail(&self, session_id: i64, limit: usize) -> anyhow::Result<Vec<LineRow>> {
        let conn = self.reader();
        let sql = format!(
            "SELECT {LINE_COLS} FROM lines WHERE session_id = ?1 ORDER BY id DESC LIMIT ?2"
        );
        let mut stmt = conn.prepare(&sql)?;
        let mut rows = stmt
            .query_map(params![session_id, limit as i64], map_line)?
            .collect::<Result<Vec<_>, _>>()?;
        rows.reverse();
        Ok(rows)
    }

    pub fn lines_overlapping(
        &self,
        session_id: i64,
        from_ns: i64,
        to_ns: i64,
        limit: usize,
    ) -> anyhow::Result<Vec<LineRow>> {
        let conn = self.reader();
        let sql = format!(
            "SELECT {LINE_COLS} FROM lines
             WHERE session_id = ?1 AND end_wall_ns >= ?2 AND start_wall_ns <= ?3
             ORDER BY id LIMIT ?4"
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(params![session_id, from_ns, to_ns, limit as i64], map_line)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }

    pub fn all_lines(&self, session_id: i64) -> anyhow::Result<Vec<LineRow>> {
        let conn = self.reader();
        let sql = format!("SELECT {LINE_COLS} FROM lines WHERE session_id = ?1 ORDER BY id");
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(params![session_id], map_line)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }

    fn writer(&self) -> MutexGuard<'_, Connection> {
        self.writer.lock().unwrap_or_else(|err| err.into_inner())
    }

    fn reader(&self) -> MutexGuard<'_, Connection> {
        self.reader.lock().unwrap_or_else(|err| err.into_inner())
    }
}

pub fn clamp_tail_bytes(n: Option<usize>) -> usize {
    match n {
        None | Some(0) => DEFAULT_TAIL_BYTES,
        Some(n) => n.min(MAX_TAIL_BYTES),
    }
}

/// 用行上的偏移把原始字节切回来。`chunks` 需要包含这一行覆盖的全部分片。
#[allow(dead_code)]
pub fn reconstruct_line(chunks: &[ChunkRow], line: &LineRow) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let mut saw_start = false;
    let mut saw_end = false;
    for chunk in chunks {
        if chunk.session_id != line.session_id {
            continue;
        }
        if chunk.id < line.start_chunk_id || chunk.id > line.end_chunk_id {
            continue;
        }
        let start = if chunk.id == line.start_chunk_id {
            line.start_off
        } else {
            0
        };
        let end = if chunk.id == line.end_chunk_id {
            line.end_off
        } else {
            chunk.data.len() as i64
        };
        if start < 0 || end < start || end as usize > chunk.data.len() {
            return None;
        }
        out.extend_from_slice(&chunk.data[start as usize..end as usize]);
        if chunk.id == line.start_chunk_id {
            saw_start = true;
        }
        if chunk.id == line.end_chunk_id {
            saw_end = true;
        }
    }
    if saw_start && saw_end {
        Some(out)
    } else {
        None
    }
}

fn tune(conn: &Connection, writer: bool) -> anyhow::Result<()> {
    conn.execute_batch(
        "PRAGMA foreign_keys = ON;
         PRAGMA busy_timeout = 5000;",
    )?;
    if writer {
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;",
        )?;
    } else {
        conn.execute_batch("PRAGMA query_only = ON;")?;
    }
    Ok(())
}

fn insert_line(
    tx: &Transaction<'_>,
    session_id: i64,
    line: &FinishedLine,
) -> anyhow::Result<LineRow> {
    tx.execute(
        "INSERT INTO lines (
            session_id, dir, start_wall_ns, end_wall_ns, start_mono_ns, end_mono_ns,
            start_chunk_id, end_chunk_id, start_off, end_off, break_chunk_id, break_off,
            broken, text
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
        params![
            session_id,
            line.dir.as_i64(),
            line.start_wall_ns,
            line.end_wall_ns,
            line.start_mono_ns,
            line.end_mono_ns,
            line.start_chunk_id,
            line.end_chunk_id,
            line.start_off,
            line.end_off,
            line.break_chunk_id,
            line.break_off,
            line.broken as i64,
            line.text,
        ],
    )?;
    Ok(LineRow {
        id: tx.last_insert_rowid(),
        session_id,
        dir: line.dir,
        text: line.text.clone(),
        start_wall_ns: line.start_wall_ns,
        end_wall_ns: line.end_wall_ns,
        start_mono_ns: line.start_mono_ns,
        end_mono_ns: line.end_mono_ns,
        start_chunk_id: line.start_chunk_id,
        end_chunk_id: line.end_chunk_id,
        start_off: line.start_off,
        end_off: line.end_off,
        break_chunk_id: line.break_chunk_id,
        break_off: line.break_off,
        broken: line.broken,
    })
}

fn map_session(row: &rusqlite::Row<'_>) -> rusqlite::Result<SessionRow> {
    Ok(SessionRow {
        id: row.get(0)?,
        device: row.get(1)?,
        baud: row.get(2)?,
        data_bits: row.get(3)?,
        parity: row.get(4)?,
        stop_bits: row.get(5)?,
        flow: row.get(6)?,
        dtr: row.get::<_, i64>(7)? != 0,
        rts: row.get::<_, i64>(8)? != 0,
        started_wall_ns: row.get(9)?,
        started_mono_ns: row.get(10)?,
        ended_wall_ns: row.get(11)?,
        ended_mono_ns: row.get(12)?,
        rx_bytes: row.get(13)?,
        tx_bytes: row.get(14)?,
    })
}

fn map_chunk(row: &rusqlite::Row<'_>) -> rusqlite::Result<ChunkRow> {
    Ok(ChunkRow {
        id: row.get(0)?,
        session_id: row.get(1)?,
        dir: Dir::from_i64(row.get(2)?),
        ts_wall_ns: row.get(3)?,
        ts_mono_ns: row.get(4)?,
        data: row.get(5)?,
        source: row.get(6)?,
    })
}

fn map_line(row: &rusqlite::Row<'_>) -> rusqlite::Result<LineRow> {
    Ok(LineRow {
        id: row.get(0)?,
        session_id: row.get(1)?,
        dir: Dir::from_i64(row.get(2)?),
        start_wall_ns: row.get(3)?,
        end_wall_ns: row.get(4)?,
        start_mono_ns: row.get(5)?,
        end_mono_ns: row.get(6)?,
        start_chunk_id: row.get(7)?,
        end_chunk_id: row.get(8)?,
        start_off: row.get(9)?,
        end_off: row.get(10)?,
        break_chunk_id: row.get(11)?,
        break_off: row.get(12)?,
        broken: row.get::<_, i64>(13)? != 0,
        text: row.get(14)?,
    })
}

#[cfg(test)]
pub(crate) struct TempDb {
    pub path: std::path::PathBuf,
    pub db: std::sync::Arc<Db>,
}

#[cfg(test)]
pub(crate) fn temp_db() -> TempDb {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!("uart-daemon-{}-{n}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let db = std::sync::Arc::new(Db::open(&path).expect("temp db"));
    TempDb { path, db }
}

#[cfg(test)]
impl Drop for TempDb {
    fn drop(&mut self) {
        let name = self.path.to_string_lossy().to_string();
        let _ = std::fs::remove_file(&self.path);
        let _ = std::fs::remove_file(format!("{name}-wal"));
        let _ = std::fs::remove_file(format!("{name}-shm"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PortConfig;
    use crate::linebuf::LineAssembler;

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
}

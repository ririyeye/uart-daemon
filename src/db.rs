//! SQLite 是事后还原的依据。顺序以 `id` 为准。
//!
//! - `chunks`：一次 `read` / `write` 的原始字节。时间是用户态拿到这一批字节的时刻，
//!   不是每个 bit 的线路时间。`ts_wall_ns` 给人看，`ts_mono_ns` 量间隔。
//! - `lines`：从 chunk 切出来的文本索引。`text` 是有损 UTF-8。
//!   内容字节是 `[start_off, end_off)`，不含换行；`break_*` 指向 `\n` 或 `\r`。
//!   同一行可以跨多个 chunk。用 [`reconstruct_line`] 能把原文切回来。
//! - 库文件加上 WAL 超过 [`MAX_DB_BYTES`] 时，按 `chunks.id` 从最早的记录删掉约
//!   [`PRUNE_BYTES`] 的原始字节，并删掉指向这些字节的文本行。写入不中断。

use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

use anyhow::Context;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use tracing::{info, warn};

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
/// 打开页面时先拿这么多行更早的文本，翻页也按这个大小。
pub const HISTORY_LINES: usize = 200;

/// 数据库文件、WAL、共享内存加在一起的上限。
pub const MAX_DB_BYTES: u64 = 4 * 1024 * 1024 * 1024;
/// 触顶之后一次删掉的最早原始字节。留出一段空页，避免每写一条就删一次。
pub const PRUNE_BYTES: u64 = 500 * 1024 * 1024;
/// 检查点之后 WAL 文件最多留这么大。
const WAL_LIMIT_BYTES: u64 = 32 * 1024 * 1024;
/// 已经很大的旧库不做整库 VACUUM，避免启动时再占一倍磁盘。
const RECLAIM_REWRITE_LIMIT: u64 = 512 * 1024 * 1024;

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
CREATE INDEX IF NOT EXISTS idx_sessions_device ON sessions(device);

CREATE TABLE IF NOT EXISTS saved_port (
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
"#;

const MIGRATE_V1_TO_V2: &str = "
CREATE INDEX IF NOT EXISTS idx_sessions_device ON sessions(device);
CREATE TABLE IF NOT EXISTS saved_port (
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
";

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
    pub has_newer: bool,
}

pub struct Db {
    writer: Mutex<Connection>,
    reader: Mutex<Connection>,
    path: PathBuf,
    max_bytes: u64,
    prune_bytes: u64,
}

impl Db {
    pub fn open(path: &Path) -> anyhow::Result<Self> {
        Self::open_limited(path, MAX_DB_BYTES, PRUNE_BYTES)
    }

    fn open_limited(path: &Path, max_bytes: u64, prune_bytes: u64) -> anyhow::Result<Self> {
        if max_bytes < 64 * 1024 {
            anyhow::bail!("数据库上限至少为 64KB");
        }
        if prune_bytes == 0 || prune_bytes >= max_bytes {
            anyhow::bail!("每次删除的大小必须小于数据库上限");
        }
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)
                    .with_context(|| format!("创建数据库目录失败: {}", parent.display()))?;
            }
        }
        let new_file = std::fs::metadata(path)
            .map(|meta| meta.len() == 0)
            .unwrap_or(true);
        let writer = Connection::open(path)
            .with_context(|| format!("打开数据库失败: {}", path.display()))?;
        // 必须在第一笔写入之前设置，已经有数据的库改由 try_enable_incremental 处理。
        if new_file {
            writer
                .execute_batch("PRAGMA auto_vacuum = INCREMENTAL;")
                .context("设置增量回收失败")?;
        }
        tune(&writer, true)?;
        let version: i64 = writer
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .context("读取数据库版本失败")?;
        migrate(&writer, version).with_context(|| format!("升级数据库失败: {}", path.display()))?;
        try_enable_incremental(&writer, path)?;
        apply_page_cap(&writer, max_bytes)?;
        let reader = Connection::open(path)
            .with_context(|| format!("打开数据库失败: {}", path.display()))?;
        tune(&reader, false)?;
        let db = Self {
            writer: Mutex::new(writer),
            reader: Mutex::new(reader),
            path: path.to_path_buf(),
            max_bytes,
            prune_bytes,
        };
        {
            let mut conn = db.writer();
            db.ensure_capacity(&mut conn, 0)?;
        }
        Ok(db)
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
        // 原始字节之外，文本行还会再占一份差不多的空间。
        let incoming = (data.len() as u64).saturating_mul(2).saturating_add(8192);
        self.ensure_capacity(&mut conn, incoming)?;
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
        let incoming = finished
            .iter()
            .map(|line| line.text.len() as u64 + 128)
            .sum::<u64>()
            .saturating_add(4096);
        self.ensure_capacity(&mut conn, incoming)?;
        let tx = conn.transaction()?;
        let mut lines = Vec::with_capacity(finished.len());
        for line in finished {
            lines.push(insert_line(&tx, session_id, line)?);
        }
        tx.commit()?;
        Ok(lines)
    }

    pub fn tail_chunks(&self, session_id: i64, max_bytes: usize) -> anyhow::Result<ChunkWindow> {
        self.chunks_before(session_id, None, max_bytes)
    }

    pub fn chunks_before(
        &self,
        session_id: i64,
        before_id: Option<i64>,
        max_bytes: usize,
    ) -> anyhow::Result<ChunkWindow> {
        let max_bytes = max_bytes.max(1) as i64;
        let upper = before_id.map_or(i64::MAX, |id| id.saturating_sub(1));
        // The size scan, offset and payload must all describe the same WAL snapshot.
        let reader = self.reader();
        let conn = reader.unchecked_transaction()?;
        let (first_id, truncated) = {
            let mut stmt = conn.prepare(
                "SELECT id, LENGTH(data) FROM chunks WHERE session_id = ?1 AND id <= ?2 ORDER BY id DESC",
            )?;
            let mut rows = stmt.query(params![session_id, upper])?;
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
                has_newer: false,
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
             WHERE session_id = ?1 AND id BETWEEN ?2 AND ?3 ORDER BY id"
        );
        let mut stmt = conn.prepare(&sql)?;
        let chunks = stmt
            .query_map(params![session_id, first_id, upper], map_chunk)?
            .collect::<Result<Vec<_>, _>>()?;
        let has_newer = if before_id.is_some() {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM chunks WHERE session_id = ?1 AND id >= ?2)",
                params![session_id, before_id.unwrap()],
                |row| row.get::<_, i64>(0),
            )? != 0
        } else {
            false
        };
        Ok(ChunkWindow {
            chunks,
            base_offset: base_offset.max(0) as u64,
            truncated,
            has_newer,
        })
    }

    /// 从最老或 `after_id` 之后取一段原始字节。`after_id` 为空表示从会话开头取。
    pub fn chunks_after(
        &self,
        session_id: i64,
        after_id: Option<i64>,
        max_bytes: usize,
    ) -> anyhow::Result<ChunkWindow> {
        let max_bytes = max_bytes.max(1) as i64;
        let lower = after_id.unwrap_or(0);
        let reader = self.reader();
        let conn = reader.unchecked_transaction()?;
        let (first_id, last_id, has_newer) = {
            let mut stmt = conn.prepare(
                "SELECT id, LENGTH(data) FROM chunks WHERE session_id = ?1 AND id > ?2 ORDER BY id ASC",
            )?;
            let mut rows = stmt.query(params![session_id, lower])?;
            let mut first_id = None;
            let mut last_id = None;
            let mut total = 0i64;
            let mut taken = 0usize;
            let mut has_newer = false;
            loop {
                let Some(row) = rows.next()? else {
                    break;
                };
                let id: i64 = row.get(0)?;
                let len: i64 = row.get(1)?;
                if taken > 0 && total >= max_bytes {
                    has_newer = true;
                    break;
                }
                if first_id.is_none() {
                    first_id = Some(id);
                }
                last_id = Some(id);
                total += len;
                taken += 1;
            }
            (first_id, last_id, has_newer)
        };
        finish_chunk_window(&conn, session_id, first_id, last_id, has_newer)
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
        Ok(self.session_lines_before(session_id, None, limit)?.lines)
    }

    pub fn session_lines_before(
        &self,
        session_id: i64,
        before_id: Option<i64>,
        limit: usize,
    ) -> anyhow::Result<HistoryPage> {
        let conn = self.reader();
        let sql = format!(
            "SELECT {LINE_COLS} FROM lines WHERE session_id = ?1 AND id <= ?2 ORDER BY id DESC LIMIT ?3"
        );
        let mut stmt = conn.prepare(&sql)?;
        let mut rows = stmt
            .query_map(
                params![
                    session_id,
                    before_id.map_or(i64::MAX, |id| id.saturating_sub(1)),
                    limit as i64 + 1
                ],
                map_line,
            )?
            .collect::<Result<Vec<_>, _>>()?;
        let has_more = rows.len() > limit;
        rows.truncate(limit);
        rows.reverse();
        Ok(HistoryPage {
            lines: rows,
            has_more,
        })
    }

    pub fn session_lines_after(
        &self,
        session_id: i64,
        after_id: Option<i64>,
        limit: usize,
    ) -> anyhow::Result<SeekPage> {
        let limit = limit.clamp(1, 5000);
        let conn = self.reader();
        let sql = format!(
            "SELECT {LINE_COLS} FROM lines WHERE session_id = ?1 AND id > ?2 ORDER BY id ASC LIMIT ?3"
        );
        let mut rows = {
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt
                .query_map(
                    params![session_id, after_id.unwrap_or(0), limit as i64 + 1],
                    map_line,
                )?
                .collect::<Result<Vec<_>, _>>()?;
            rows
        };
        let has_newer = rows.len() > limit;
        rows.truncate(limit);
        let has_older = match rows.first() {
            Some(first) => {
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM lines WHERE session_id = ?1 AND id < ?2)",
                    params![session_id, first.id],
                    |row| row.get::<_, i64>(0),
                )? != 0
            }
            None => after_id.unwrap_or(0) > 0,
        };
        Ok(SeekPage {
            lines: rows,
            has_older,
            has_newer,
        })
    }

    pub fn count_session_lines(&self, session_id: i64) -> anyhow::Result<i64> {
        let conn = self.reader();
        conn.query_row(
            "SELECT COUNT(*) FROM lines WHERE session_id = ?1",
            params![session_id],
            |row| row.get(0),
        )
        .map_err(Into::into)
    }

    pub fn count_session_lines_before(
        &self,
        session_id: i64,
        before_id: i64,
    ) -> anyhow::Result<i64> {
        let conn = self.reader();
        conn.query_row(
            "SELECT COUNT(*) FROM lines WHERE session_id = ?1 AND id < ?2",
            params![session_id, before_id],
            |row| row.get(0),
        )
        .map_err(Into::into)
    }

    pub fn session_lines_skip(
        &self,
        session_id: i64,
        skip: usize,
        limit: usize,
    ) -> anyhow::Result<SeekPage> {
        let after = skip_session_line_id(self, session_id, skip)?;
        match after {
            SkipAnchor::Empty => Ok(SeekPage {
                lines: Vec::new(),
                has_older: skip > 0,
                has_newer: false,
            }),
            SkipAnchor::Start => self.session_lines_after(session_id, None, limit),
            SkipAnchor::After(id) => self.session_lines_after(session_id, Some(id), limit),
        }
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

    /// 文件加上 WAL 到了上限，并且空页不够这次写入，就从最小的 `chunks.id` 开始删。
    fn ensure_capacity(&self, conn: &mut Connection, incoming: u64) -> anyhow::Result<()> {
        let need = incoming.saturating_add(reserve_bytes(self.prune_bytes));
        for _ in 0..32 {
            let total = stored_bytes(&self.path);
            if total.saturating_add(incoming) < self.max_bytes {
                return Ok(());
            }
            let freelist = freelist_bytes(conn)?;
            let room = freelist.saturating_add(self.max_bytes.saturating_sub(total));
            if room >= need {
                return Ok(());
            }
            checkpoint_truncate(conn)?;
            let total = stored_bytes(&self.path);
            if total.saturating_add(incoming) < self.max_bytes {
                return Ok(());
            }
            let freelist = freelist_bytes(conn)?;
            let room = freelist.saturating_add(self.max_bytes.saturating_sub(total));
            if room >= need {
                return Ok(());
            }
            if self.prune_oldest(conn)? == 0 {
                warn!(
                    total,
                    incoming,
                    max_bytes = self.max_bytes,
                    "数据库已到上限，没有更早的记录可以删"
                );
                return Ok(());
            }
        }
        warn!(
            max_bytes = self.max_bytes,
            "连续清理后数据库仍然超过大小上限"
        );
        Ok(())
    }

    /// 删掉最早的一段原始字节，以及引用这些 chunk 的文本行。
    /// 已经结束、并且没有剩余字节的会话一并去掉。返回删掉的原始字节数。
    fn prune_oldest(&self, conn: &mut Connection) -> anyhow::Result<u64> {
        let total_payload: i64 = conn
            .query_row(
                "SELECT COALESCE(SUM(LENGTH(data)), 0) FROM chunks",
                [],
                |row| row.get(0),
            )
            .context("统计已存字节失败")?;
        let total_payload = total_payload.max(0) as u64;
        let protect = protect_bytes(self.max_bytes);
        if total_payload <= protect {
            return Ok(0);
        }
        let goal = self.prune_bytes.min(total_payload - protect);
        if goal == 0 {
            return Ok(0);
        }

        let (cutoff, removed) = {
            let mut stmt = conn.prepare(
                "SELECT id, LENGTH(data) FROM chunks WHERE id > ?1 ORDER BY id LIMIT 8000",
            )?;
            let mut last = 0i64;
            let mut sum = 0u64;
            let mut cutoff = None;
            loop {
                let batch: Vec<(i64, i64)> = {
                    let mapped = stmt.query_map(params![last], |row| {
                        Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
                    })?;
                    mapped.collect::<Result<Vec<_>, _>>()?
                };
                if batch.is_empty() {
                    break;
                }
                let mut stop = false;
                for (id, len) in batch {
                    let next = sum.saturating_add(len.max(0) as u64);
                    if total_payload.saturating_sub(next) < protect {
                        stop = true;
                        break;
                    }
                    last = id;
                    sum = next;
                    cutoff = Some(id);
                    if sum >= goal {
                        stop = true;
                        break;
                    }
                }
                if stop {
                    break;
                }
            }
            let Some(cutoff) = cutoff else {
                return Ok(0);
            };
            (cutoff, sum)
        };

        let tx = conn.transaction().context("开始清理事务失败")?;
        let deleted_lines = tx.execute(
            "DELETE FROM lines
             WHERE start_chunk_id <= ?1
                OR end_chunk_id <= ?1
                OR break_chunk_id <= ?1",
            params![cutoff],
        )?;
        let deleted_chunks = tx.execute("DELETE FROM chunks WHERE id <= ?1", params![cutoff])?;
        let deleted_sessions = tx.execute(
            "DELETE FROM sessions
             WHERE ended_wall_ns IS NOT NULL
               AND NOT EXISTS (
                   SELECT 1 FROM chunks WHERE chunks.session_id = sessions.id
               )",
            [],
        )?;
        tx.commit().context("提交清理事务失败")?;
        reclaim_free_pages(conn)?;
        info!(
            removed_bytes = removed,
            deleted_chunks,
            deleted_lines,
            deleted_sessions,
            max_bytes = self.max_bytes,
            "数据库达到大小上限，已从最早的记录删除一段"
        );
        Ok(removed)
    }
}

fn reclaim_free_pages(conn: &Connection) -> anyhow::Result<()> {
    checkpoint_truncate(conn)?;
    let mode: i64 = conn.query_row("PRAGMA auto_vacuum", [], |row| row.get(0))?;
    if mode != 2 {
        return Ok(());
    }
    if let Err(err) = conn.execute_batch("PRAGMA incremental_vacuum;") {
        warn!("回收数据库空页失败，后续写入会复用这些空页: {err:#}");
    }
    Ok(())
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

fn migrate(conn: &Connection, version: i64) -> anyhow::Result<()> {
    match version {
        0 => {
            conn.execute_batch(SCHEMA).context("创建数据库表失败")?;
            conn.execute_batch("PRAGMA user_version = 2")
                .context("写入数据库版本失败")?;
        }
        1 => {
            conn.execute_batch(MIGRATE_V1_TO_V2)
                .context("升级到版本 2 失败")?;
            conn.execute_batch("PRAGMA user_version = 2")
                .context("写入数据库版本失败")?;
        }
        2 => {}
        other => anyhow::bail!("数据库版本 {other} 与当前程序不兼容"),
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SavedPort {
    pub device: String,
    pub baud: u32,
    pub data_bits: u8,
    pub parity: String,
    pub stop_bits: String,
    pub flow: String,
    pub dtr: bool,
    pub rts: bool,
}

impl SavedPort {
    pub fn to_config(&self) -> PortConfig {
        PortConfig {
            device: self.device.clone(),
            baud: self.baud,
            data_bits: self.data_bits,
            parity: self.parity.clone(),
            stop_bits: self.stop_bits.clone(),
            flow: self.flow.clone(),
            dtr: self.dtr,
            rts: self.rts,
            exclusive: true,
        }
    }
}

pub struct HistoryPage {
    pub lines: Vec<LineRow>,
    pub has_more: bool,
}

pub struct SeekPage {
    pub lines: Vec<LineRow>,
    pub has_older: bool,
    pub has_newer: bool,
}

impl Db {
    pub fn save_last_port(&self, cfg: &PortConfig, ts: Stamp) -> anyhow::Result<()> {
        let mut conn = self.writer();
        let tx = conn.transaction()?;
        tx.execute("UPDATE saved_port SET is_last = 0 WHERE is_last != 0", [])?;
        tx.execute(
            "INSERT INTO saved_port (
                device, baud, data_bits, parity, stop_bits, flow, dtr, rts, is_last, updated_wall_ns
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 1, ?9)
             ON CONFLICT(device) DO UPDATE SET
                baud = excluded.baud,
                data_bits = excluded.data_bits,
                parity = excluded.parity,
                stop_bits = excluded.stop_bits,
                flow = excluded.flow,
                dtr = excluded.dtr,
                rts = excluded.rts,
                is_last = 1,
                updated_wall_ns = excluded.updated_wall_ns",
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
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn load_last_port(&self) -> anyhow::Result<Option<SavedPort>> {
        let conn = self.reader();
        conn.query_row(
            "SELECT device, baud, data_bits, parity, stop_bits, flow, dtr, rts
             FROM saved_port WHERE is_last = 1",
            [],
            map_saved_port,
        )
        .optional()
        .map_err(Into::into)
    }

    pub fn list_saved_ports(&self) -> anyhow::Result<Vec<SavedPort>> {
        let conn = self.reader();
        let mut stmt = conn.prepare(
            "SELECT device, baud, data_bits, parity, stop_bits, flow, dtr, rts FROM saved_port
             ORDER BY is_last DESC, updated_wall_ns DESC",
        )?;
        let rows = stmt.query_map([], map_saved_port)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }

    pub fn latest_session_for_device(&self, device: &str) -> anyhow::Result<Option<SessionRow>> {
        let (predicate, keys) = device_filter(device);
        if keys.is_empty() {
            return Ok(None);
        }
        let sql = format!(
            "SELECT {SESSION_COLS} FROM sessions WHERE {predicate} ORDER BY id DESC LIMIT 1"
        );
        let conn = self.reader();
        let mut stmt = conn.prepare(&sql)?;
        let values = keys.into_iter().map(rusqlite::types::Value::Text);
        stmt.query_row(rusqlite::params_from_iter(values), map_session)
            .optional()
            .map_err(Into::into)
    }

    /// 按设备翻页；before_id 是不包含在结果中的行游标。
    pub fn history_lines(
        &self,
        device: &str,
        before_id: Option<i64>,
        exclude_session: Option<i64>,
        limit: usize,
    ) -> anyhow::Result<HistoryPage> {
        self.device_line_page(device, before_id, exclude_session, None, limit)
    }

    pub fn prior_session_lines(
        &self,
        device: &str,
        session_id: i64,
        limit: usize,
    ) -> anyhow::Result<HistoryPage> {
        self.device_line_page(device, None, None, Some(session_id), limit)
    }

    fn device_line_page(
        &self,
        device: &str,
        before_id: Option<i64>,
        exclude_session: Option<i64>,
        before_session: Option<i64>,
        limit: usize,
    ) -> anyhow::Result<HistoryPage> {
        let limit = limit.clamp(1, 5000);
        let (predicate, keys) = device_filter(device);
        if keys.is_empty() {
            return Ok(HistoryPage {
                lines: Vec::new(),
                has_more: false,
            });
        }
        let exclude_slot = keys.len() + 1;
        let before_slot = exclude_slot + 1;
        let session_slot = before_slot + 1;
        let limit_slot = session_slot + 1;
        let sql = format!(
            "SELECT {LINE_COLS} FROM lines
             WHERE session_id IN (SELECT id FROM sessions WHERE {predicate})
               AND (?{exclude_slot} = 0 OR session_id != ?{exclude_slot})
               AND id <= ?{before_slot}
               AND session_id <= ?{session_slot}
             ORDER BY id DESC
             LIMIT ?{limit_slot}"
        );
        let conn = self.reader();
        let mut stmt = conn.prepare(&sql)?;
        let mut values: Vec<rusqlite::types::Value> =
            keys.into_iter().map(rusqlite::types::Value::Text).collect();
        values.push((exclude_session.unwrap_or(0)).into());
        values.push(
            before_id
                .filter(|id| *id != 0)
                .map_or(i64::MAX, |id| id.saturating_sub(1))
                .into(),
        );
        values.push(
            before_session
                .map_or(i64::MAX, |id| id.saturating_sub(1))
                .into(),
        );
        values.push(((limit + 1) as i64).into());
        let params = rusqlite::params_from_iter(values);
        let mut rows = stmt
            .query_map(params, map_line)?
            .collect::<Result<Vec<_>, _>>()?;
        let has_more = rows.len() > limit;
        rows.truncate(limit);
        rows.reverse();
        Ok(HistoryPage {
            lines: rows,
            has_more,
        })
    }

    pub fn history_lines_after(
        &self,
        device: &str,
        after_id: Option<i64>,
        exclude_session: Option<i64>,
        limit: usize,
    ) -> anyhow::Result<SeekPage> {
        self.device_line_seek(device, after_id, exclude_session, limit)
    }

    pub fn count_history_lines(
        &self,
        device: &str,
        exclude_session: Option<i64>,
    ) -> anyhow::Result<i64> {
        let (predicate, keys) = device_filter(device);
        if keys.is_empty() {
            return Ok(0);
        }
        let exclude_slot = keys.len() + 1;
        let sql = format!(
            "SELECT COUNT(*) FROM lines
             WHERE session_id IN (SELECT id FROM sessions WHERE {predicate})
               AND (?{exclude_slot} = 0 OR session_id != ?{exclude_slot})"
        );
        let conn = self.reader();
        let mut values: Vec<rusqlite::types::Value> =
            keys.into_iter().map(rusqlite::types::Value::Text).collect();
        values.push((exclude_session.unwrap_or(0)).into());
        conn.query_row(&sql, rusqlite::params_from_iter(values), |row| row.get(0))
            .map_err(Into::into)
    }

    pub fn count_history_lines_before(
        &self,
        device: &str,
        exclude_session: Option<i64>,
        before_id: i64,
    ) -> anyhow::Result<i64> {
        let (predicate, keys) = device_filter(device);
        if keys.is_empty() {
            return Ok(0);
        }
        let exclude_slot = keys.len() + 1;
        let before_slot = exclude_slot + 1;
        let sql = format!(
            "SELECT COUNT(*) FROM lines
             WHERE session_id IN (SELECT id FROM sessions WHERE {predicate})
               AND (?{exclude_slot} = 0 OR session_id != ?{exclude_slot})
               AND id < ?{before_slot}"
        );
        let conn = self.reader();
        let mut values: Vec<rusqlite::types::Value> =
            keys.into_iter().map(rusqlite::types::Value::Text).collect();
        values.push((exclude_session.unwrap_or(0)).into());
        values.push(before_id.into());
        conn.query_row(&sql, rusqlite::params_from_iter(values), |row| row.get(0))
            .map_err(Into::into)
    }

    pub fn history_lines_skip(
        &self,
        device: &str,
        exclude_session: Option<i64>,
        skip: usize,
        limit: usize,
    ) -> anyhow::Result<SeekPage> {
        let after = skip_history_line_id(self, device, exclude_session, skip)?;
        match after {
            SkipAnchor::Empty => Ok(SeekPage {
                lines: Vec::new(),
                has_older: skip > 0,
                has_newer: false,
            }),
            SkipAnchor::Start => self.history_lines_after(device, None, exclude_session, limit),
            SkipAnchor::After(id) => {
                self.history_lines_after(device, Some(id), exclude_session, limit)
            }
        }
    }

    fn device_line_seek(
        &self,
        device: &str,
        after_id: Option<i64>,
        exclude_session: Option<i64>,
        limit: usize,
    ) -> anyhow::Result<SeekPage> {
        let limit = limit.clamp(1, 5000);
        let (predicate, keys) = device_filter(device);
        if keys.is_empty() {
            return Ok(SeekPage {
                lines: Vec::new(),
                has_older: false,
                has_newer: false,
            });
        }
        let exclude_slot = keys.len() + 1;
        let after_slot = exclude_slot + 1;
        let limit_slot = after_slot + 1;
        let sql = format!(
            "SELECT {LINE_COLS} FROM lines
             WHERE session_id IN (SELECT id FROM sessions WHERE {predicate})
               AND (?{exclude_slot} = 0 OR session_id != ?{exclude_slot})
               AND id > ?{after_slot}
             ORDER BY id ASC
             LIMIT ?{limit_slot}"
        );
        let conn = self.reader();
        let mut values: Vec<rusqlite::types::Value> =
            keys.into_iter().map(rusqlite::types::Value::Text).collect();
        values.push((exclude_session.unwrap_or(0)).into());
        values.push(after_id.unwrap_or(0).into());
        values.push(((limit + 1) as i64).into());
        let mut rows = {
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt
                .query_map(rusqlite::params_from_iter(values), map_line)?
                .collect::<Result<Vec<_>, _>>()?;
            rows
        };
        let has_newer = rows.len() > limit;
        rows.truncate(limit);
        let has_older = if let Some(first) = rows.first() {
            history_exists_before(&conn, device, exclude_session, first.id)?
        } else if after_id.unwrap_or(0) > 0 {
            history_exists_any(&conn, device, exclude_session)?
        } else {
            false
        };
        Ok(SeekPage {
            lines: rows,
            has_older,
            has_newer,
        })
    }
}

enum SkipAnchor {
    Start,
    After(i64),
    Empty,
}

fn finish_chunk_window(
    conn: &Connection,
    session_id: i64,
    first_id: Option<i64>,
    last_id: Option<i64>,
    has_newer: bool,
) -> anyhow::Result<ChunkWindow> {
    let (Some(first_id), Some(last_id)) = (first_id, last_id) else {
        return Ok(ChunkWindow {
            chunks: Vec::new(),
            base_offset: 0,
            truncated: false,
            has_newer: false,
        });
    };
    let base_offset: i64 = conn.query_row(
        "SELECT COALESCE(SUM(LENGTH(data)), 0)
         FROM chunks WHERE session_id = ?1 AND id < ?2",
        params![session_id, first_id],
        |row| row.get(0),
    )?;
    let truncated = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM chunks WHERE session_id = ?1 AND id < ?2)",
        params![session_id, first_id],
        |row| row.get::<_, i64>(0),
    )? != 0;
    let sql = format!(
        "SELECT {CHUNK_COLS} FROM chunks
         WHERE session_id = ?1 AND id BETWEEN ?2 AND ?3 ORDER BY id"
    );
    let mut stmt = conn.prepare(&sql)?;
    let chunks = stmt
        .query_map(params![session_id, first_id, last_id], map_chunk)?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ChunkWindow {
        chunks,
        base_offset: base_offset.max(0) as u64,
        truncated,
        has_newer,
    })
}

fn skip_session_line_id(db: &Db, session_id: i64, skip: usize) -> anyhow::Result<SkipAnchor> {
    if skip == 0 {
        return Ok(SkipAnchor::Start);
    }
    let conn = db.reader();
    let mut last = 0i64;
    let mut left = skip;
    while left > 0 {
        let batch = left.min(5000) as i64;
        let mut stmt = conn.prepare(
            "SELECT id FROM lines WHERE session_id = ?1 AND id > ?2 ORDER BY id ASC LIMIT ?3",
        )?;
        let ids = stmt
            .query_map(params![session_id, last, batch], |row| row.get::<_, i64>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        if ids.is_empty() {
            return Ok(SkipAnchor::Empty);
        }
        last = *ids.last().unwrap();
        left -= ids.len();
        if ids.len() < batch as usize {
            return Ok(if left == 0 {
                SkipAnchor::After(last)
            } else {
                SkipAnchor::Empty
            });
        }
    }
    Ok(SkipAnchor::After(last))
}

fn skip_history_line_id(
    db: &Db,
    device: &str,
    exclude_session: Option<i64>,
    skip: usize,
) -> anyhow::Result<SkipAnchor> {
    if skip == 0 {
        return Ok(SkipAnchor::Start);
    }
    let (predicate, keys) = device_filter(device);
    if keys.is_empty() {
        return Ok(SkipAnchor::Empty);
    }
    let exclude_slot = keys.len() + 1;
    let after_slot = exclude_slot + 1;
    let limit_slot = after_slot + 1;
    let sql = format!(
        "SELECT id FROM lines
         WHERE session_id IN (SELECT id FROM sessions WHERE {predicate})
           AND (?{exclude_slot} = 0 OR session_id != ?{exclude_slot})
           AND id > ?{after_slot}
         ORDER BY id ASC
         LIMIT ?{limit_slot}"
    );
    let conn = db.reader();
    let mut last = 0i64;
    let mut left = skip;
    while left > 0 {
        let batch = left.min(5000);
        let mut values: Vec<rusqlite::types::Value> = keys
            .iter()
            .cloned()
            .map(rusqlite::types::Value::Text)
            .collect();
        values.push((exclude_session.unwrap_or(0)).into());
        values.push(last.into());
        values.push((batch as i64).into());
        let ids = {
            let mut stmt = conn.prepare(&sql)?;
            let ids = stmt
                .query_map(rusqlite::params_from_iter(values), |row| {
                    row.get::<_, i64>(0)
                })?
                .collect::<Result<Vec<_>, _>>()?;
            ids
        };
        if ids.is_empty() {
            return Ok(SkipAnchor::Empty);
        }
        last = *ids.last().unwrap();
        left -= ids.len();
        if ids.len() < batch {
            return Ok(if left == 0 {
                SkipAnchor::After(last)
            } else {
                SkipAnchor::Empty
            });
        }
    }
    Ok(SkipAnchor::After(last))
}

fn history_exists_before(
    conn: &Connection,
    device: &str,
    exclude_session: Option<i64>,
    before_id: i64,
) -> anyhow::Result<bool> {
    let (predicate, keys) = device_filter(device);
    if keys.is_empty() {
        return Ok(false);
    }
    let exclude_slot = keys.len() + 1;
    let before_slot = exclude_slot + 1;
    let sql = format!(
        "SELECT EXISTS(
            SELECT 1 FROM lines
             WHERE session_id IN (SELECT id FROM sessions WHERE {predicate})
               AND (?{exclude_slot} = 0 OR session_id != ?{exclude_slot})
               AND id < ?{before_slot}
         )"
    );
    let mut values: Vec<rusqlite::types::Value> =
        keys.into_iter().map(rusqlite::types::Value::Text).collect();
    values.push((exclude_session.unwrap_or(0)).into());
    values.push(before_id.into());
    Ok(
        conn.query_row(&sql, rusqlite::params_from_iter(values), |row| {
            row.get::<_, i64>(0)
        })? != 0,
    )
}

fn history_exists_any(
    conn: &Connection,
    device: &str,
    exclude_session: Option<i64>,
) -> anyhow::Result<bool> {
    let (predicate, keys) = device_filter(device);
    if keys.is_empty() {
        return Ok(false);
    }
    let exclude_slot = keys.len() + 1;
    let sql = format!(
        "SELECT EXISTS(
            SELECT 1 FROM lines
             WHERE session_id IN (SELECT id FROM sessions WHERE {predicate})
               AND (?{exclude_slot} = 0 OR session_id != ?{exclude_slot})
         )"
    );
    let mut values: Vec<rusqlite::types::Value> =
        keys.into_iter().map(rusqlite::types::Value::Text).collect();
    values.push((exclude_session.unwrap_or(0)).into());
    Ok(
        conn.query_row(&sql, rusqlite::params_from_iter(values), |row| {
            row.get::<_, i64>(0)
        })? != 0,
    )
}

/// 只对完整的 Windows COM 名使用 NOCASE。Unix 路径（包括 Windows 打开的旧库）
/// 保留原来的区分大小写、短名和 /dev 路径匹配，无需改写已有 session。
fn device_filter(device: &str) -> (String, Vec<String>) {
    #[cfg(windows)]
    if let Some(name) = crate::ports::com_port_name(device) {
        return (
            "device COLLATE NOCASE IN (?, ?)".into(),
            vec![format!(r"\\.\{name}"), name],
        );
    }
    let mut keys = Vec::new();
    let push = |keys: &mut Vec<String>, value: String| {
        if !value.is_empty() && !keys.contains(&value) {
            keys.push(value);
        }
    };
    push(&mut keys, device.to_string());
    #[cfg(unix)]
    if let Ok(real) = std::fs::canonicalize(device) {
        push(&mut keys, real.to_string_lossy().into_owned());
    }
    let short = crate::ports::short_name(device);
    if !short.is_empty() && !short.contains('/') {
        push(&mut keys, format!("/dev/{short}"));
    }
    let slots = vec!["?"; keys.len()].join(", ");
    (format!("device IN ({slots})"), keys)
}

fn map_saved_port(row: &rusqlite::Row<'_>) -> rusqlite::Result<SavedPort> {
    Ok(SavedPort {
        device: crate::ports::normalize_device(row.get_ref(0)?.as_str()?),
        baud: row.get::<_, i64>(1)? as u32,
        data_bits: row.get::<_, i64>(2)? as u8,
        parity: row.get(3)?,
        stop_bits: row.get(4)?,
        flow: row.get(5)?,
        dtr: row.get::<_, i64>(6)? != 0,
        rts: row.get::<_, i64>(7)? != 0,
    })
}

fn tune(conn: &Connection, writer: bool) -> anyhow::Result<()> {
    conn.execute_batch(
        "PRAGMA foreign_keys = ON;
         PRAGMA busy_timeout = 5000;",
    )?;
    if writer {
        // 检查点之后把 WAL 收到 32MB 以内，避免日志文件把磁盘占用撑过上限。
        conn.execute_batch(&format!(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA journal_size_limit = {WAL_LIMIT_BYTES};"
        ))?;
    } else {
        conn.execute_batch("PRAGMA query_only = ON;")?;
    }
    Ok(())
}

fn apply_page_cap(conn: &Connection, max_bytes: u64) -> anyhow::Result<()> {
    let page_size: i64 = conn
        .query_row("PRAGMA page_size", [], |row| row.get(0))
        .context("读取页大小失败")?;
    let page_size = page_size.max(1) as u64;
    let pages = (max_bytes / page_size).max(1);
    let applied: i64 = conn
        .query_row(&format!("PRAGMA max_page_count = {pages}"), [], |row| {
            row.get(0)
        })
        .context("设置数据库页数上限失败")?;
    if applied as u64 > pages {
        warn!(
            limit_pages = pages,
            applied, "数据库当前比上限大，后续写入会复用删出来的空页"
        );
    }
    Ok(())
}

fn try_enable_incremental(conn: &Connection, path: &Path) -> anyhow::Result<()> {
    let mode: i64 = conn
        .query_row("PRAGMA auto_vacuum", [], |row| row.get(0))
        .context("读取页回收模式失败")?;
    if mode == 2 {
        return Ok(());
    }
    let size = stored_bytes(path);
    if size > RECLAIM_REWRITE_LIMIT {
        info!(
            bytes = size,
            "数据库较大，启动时不整库压缩；写满后删除最早的记录并复用空页"
        );
        return Ok(());
    }
    if let Err(err) = conn.execute_batch("PRAGMA auto_vacuum = INCREMENTAL; VACUUM;") {
        warn!("没能改成增量回收，写满后仍删除最早记录并复用空页: {err:#}");
    }
    conn.execute_batch("PRAGMA journal_mode = WAL;")
        .context("恢复 WAL 模式失败")?;
    Ok(())
}

fn stored_bytes(path: &Path) -> u64 {
    file_len(path) + file_len(&sidecar(path, "-wal")) + file_len(&sidecar(path, "-shm"))
}

fn file_len(path: &Path) -> u64 {
    std::fs::metadata(path).map(|meta| meta.len()).unwrap_or(0)
}

fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

fn freelist_bytes(conn: &Connection) -> anyhow::Result<u64> {
    let page_size: i64 = conn.query_row("PRAGMA page_size", [], |row| row.get(0))?;
    let freelist: i64 = conn.query_row("PRAGMA freelist_count", [], |row| row.get(0))?;
    Ok((page_size.max(1) as u64).saturating_mul(freelist.max(0) as u64))
}

fn checkpoint_truncate(conn: &Connection) -> anyhow::Result<()> {
    let (busy, _, _): (i64, i64, i64) = conn
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .context("收缩 WAL 失败")?;
    if busy != 0 {
        warn!("WAL 正在被读取，这次没能把日志文件缩掉");
    }
    Ok(())
}

/// 已经顶到上限时，空页低于这个值才再删一段。库还小的时候按本次删除量缩小。
fn reserve_bytes(prune_bytes: u64) -> u64 {
    const RESERVE: u64 = 32 * 1024 * 1024;
    RESERVE.min(prune_bytes / 2).max(4096)
}

/// 最新这一小段不删。没写完的一行最长 16KB，chunk 编号落在这段里面。
fn protect_bytes(max_bytes: u64) -> u64 {
    const KEEP: u64 = 1024 * 1024;
    KEEP.min(max_bytes / 8).max(16 * 1024)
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
        device: crate::ports::normalize_device(row.get_ref(1)?.as_str()?),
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
    pub db: std::sync::Arc<Db>,
    // Rust 按字段声明顺序析构。Windows 需要先关闭 SQLite 再删除文件。
    _files: TempDbFiles,
}

#[cfg(test)]
struct TempDbFiles(PathBuf);

#[cfg(test)]
pub(crate) fn temp_db() -> TempDb {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!("uart-daemon-{}-{n}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let db = std::sync::Arc::new(Db::open(&path).expect("temp db"));
    TempDb {
        db,
        _files: TempDbFiles(path),
    }
}

#[cfg(test)]
pub(crate) fn temp_db_limited(max_bytes: u64, prune_bytes: u64) -> TempDb {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let path =
        std::env::temp_dir().join(format!("uart-daemon-limit-{}-{n}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let db = std::sync::Arc::new(Db::open_limited(&path, max_bytes, prune_bytes).expect("temp db"));
    TempDb {
        db,
        _files: TempDbFiles(path),
    }
}

#[cfg(test)]
impl Drop for TempDbFiles {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
        let _ = std::fs::remove_file(sidecar(&self.0, "-wal"));
        let _ = std::fs::remove_file(sidecar(&self.0, "-shm"));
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
            conn.execute_batch(super::SCHEMA).unwrap();
            conn.execute_batch("PRAGMA user_version = 2").unwrap();
        }
        let db = std::sync::Arc::new(Db::open(&path).unwrap());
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

        let size = super::stored_bytes(&tmp.db.path);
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
}

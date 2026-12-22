//! 按会话读取原始字节窗口。

use rusqlite::{params, Connection};

use super::map::map_chunk;
use super::types::{ChunkRow, ChunkWindow, CHUNK_COLS};
use super::Db;

impl Db {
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

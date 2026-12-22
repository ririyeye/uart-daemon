//! 按会话读取文本行。

use rusqlite::{params, OptionalExtension};

use super::map::{map_line, map_session};
use super::types::{
    HistoryPage, LineRow, SeekPage, SessionRow, SkipAnchor, LINE_COLS, SESSION_COLS,
};
use super::Db;

impl Db {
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

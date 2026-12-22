//! 按设备翻历史文本行。

use rusqlite::{Connection, OptionalExtension};

use super::map::{map_line, map_session};
use super::types::{HistoryPage, SeekPage, SessionRow, SkipAnchor, LINE_COLS, SESSION_COLS};
use super::Db;

impl Db {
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

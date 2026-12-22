//! `/api/chunks`、`/api/lines` 和日志下载的查询。

use serde_json::{json, Value};

use super::error::ApiError;
use super::json::{chunk_json, line_json};
use super::types::{parse_ns, ChunkQuery, LineQuery};
use crate::app::App;
use crate::linebuf::Dir;
use crate::timeutil::format_local_ns;

pub(in crate::http) fn load_chunks(app: &App, query: &ChunkQuery) -> Result<Value, ApiError> {
    let db = app.db();
    if let (Some(from_ns), Some(to_ns)) = (&query.from_ns, &query.to_ns) {
        let from_ns = parse_ns(from_ns)?;
        let to_ns = parse_ns(to_ns)?;
        let rows = db
            .chunks_time(query.session_id, from_ns, to_ns, 5000)
            .map_err(|err| ApiError::internal(err.to_string()))?;
        return Ok(json!({
            "ok": true,
            "session_id": query.session_id,
            "truncated": rows.len() == 5000,
            "base_offset": 0,
            "chunks": rows.iter().map(chunk_json).collect::<Vec<_>>(),
        }));
    }
    if query.before_id.is_some() && query.after_id.is_some() {
        return Err(ApiError::bad("before_id 和 after_id 只能填一个"));
    }
    let max_bytes = crate::db::clamp_tail_bytes(query.max_bytes);
    let window = if query.from.as_deref() == Some("oldest") || query.after_id.is_some() {
        if query.from.as_deref() == Some("oldest") && query.after_id.is_some() {
            return Err(ApiError::bad("from=oldest 和 after_id 只能填一个"));
        }
        db.chunks_after(query.session_id, query.after_id, max_bytes)
    } else {
        db.chunks_before(query.session_id, query.before_id, max_bytes)
    }
    .map_err(|err| ApiError::internal(err.to_string()))?;
    Ok(json!({
        "ok": true,
        "session_id": query.session_id,
        "truncated": window.truncated,
        "has_newer": window.has_newer,
        "base_offset": window.base_offset,
        "chunks": window.chunks.iter().map(chunk_json).collect::<Vec<_>>(),
    }))
}

pub(in crate::http) fn load_lines(app: &App, query: &LineQuery) -> Result<Value, ApiError> {
    let db = app.db();
    let limit = query
        .limit
        .unwrap_or(crate::db::HISTORY_LINES)
        .clamp(1, 5000);
    if query.before_id.is_some() && query.after_id.is_some() {
        return Err(ApiError::bad("before_id 和 after_id 只能填一个"));
    }
    if query.skip.is_some() && (query.before_id.is_some() || query.after_id.is_some()) {
        return Err(ApiError::bad("skip 不能和 before_id 或 after_id 一起用"));
    }
    let seek =
        query.skip.is_some() || query.after_id.is_some() || query.from.as_deref() == Some("oldest");
    if let Some(device) = &query.device {
        if seek {
            let page = if let Some(skip) = query.skip {
                db.history_lines_skip(device, query.exclude_session, skip, limit)
            } else if query.from.as_deref() == Some("oldest") {
                db.history_lines_after(device, None, query.exclude_session, limit)
            } else {
                db.history_lines_after(device, query.after_id, query.exclude_session, limit)
            }
            .map_err(|err| ApiError::internal(err.to_string()))?;
            let total = if query.total.unwrap_or(false) {
                Some(
                    db.count_history_lines(device, query.exclude_session)
                        .map_err(|err| ApiError::internal(err.to_string()))?,
                )
            } else {
                None
            };
            let older = page
                .lines
                .first()
                .map(|line| {
                    db.count_history_lines_before(device, query.exclude_session, line.id)
                        .map_err(|err| ApiError::internal(err.to_string()))
                })
                .transpose()?;
            return Ok(line_page_json(
                json!({ "device": device }),
                &page.lines,
                page.has_older,
                page.has_newer,
                total,
                older,
            ));
        }
        let page = db
            .history_lines(device, query.before_id, query.exclude_session, limit)
            .map_err(|err| ApiError::internal(err.to_string()))?;
        let total = if query.total.unwrap_or(false) {
            Some(
                db.count_history_lines(device, query.exclude_session)
                    .map_err(|err| ApiError::internal(err.to_string()))?,
            )
        } else {
            None
        };
        let older = page
            .lines
            .first()
            .map(|line| {
                db.count_history_lines_before(device, query.exclude_session, line.id)
                    .map_err(|err| ApiError::internal(err.to_string()))
            })
            .transpose()?;
        return Ok(line_page_json(
            json!({ "device": device }),
            &page.lines,
            page.has_more,
            query.before_id.is_some(),
            total,
            older,
        ));
    }
    let Some(session_id) = query.session_id else {
        return Err(ApiError::bad("需要 session_id 或 device"));
    };
    if seek {
        let page = if let Some(skip) = query.skip {
            db.session_lines_skip(session_id, skip, limit)
        } else if query.from.as_deref() == Some("oldest") {
            db.session_lines_after(session_id, None, limit)
        } else {
            db.session_lines_after(session_id, query.after_id, limit)
        }
        .map_err(|err| ApiError::internal(err.to_string()))?;
        let total = if query.total.unwrap_or(false) {
            Some(
                db.count_session_lines(session_id)
                    .map_err(|err| ApiError::internal(err.to_string()))?,
            )
        } else {
            None
        };
        let older = page
            .lines
            .first()
            .map(|line| {
                db.count_session_lines_before(session_id, line.id)
                    .map_err(|err| ApiError::internal(err.to_string()))
            })
            .transpose()?;
        return Ok(line_page_json(
            json!({ "session_id": session_id }),
            &page.lines,
            page.has_older,
            page.has_newer,
            total,
            older,
        ));
    }
    let (rows, has_more) = if let (Some(from_ns), Some(to_ns)) = (&query.from_ns, &query.to_ns) {
        let mut rows = db
            .lines_overlapping(session_id, parse_ns(from_ns)?, parse_ns(to_ns)?, limit + 1)
            .map_err(|err| ApiError::internal(err.to_string()))?;
        let more = rows.len() > limit;
        rows.truncate(limit);
        (rows, more)
    } else {
        let page = db
            .session_lines_before(session_id, query.before_id, limit)
            .map_err(|err| ApiError::internal(err.to_string()))?;
        (page.lines, page.has_more)
    };
    let total = if query.total.unwrap_or(false) {
        Some(
            db.count_session_lines(session_id)
                .map_err(|err| ApiError::internal(err.to_string()))?,
        )
    } else {
        None
    };
    let older = rows
        .first()
        .map(|line| {
            db.count_session_lines_before(session_id, line.id)
                .map_err(|err| ApiError::internal(err.to_string()))
        })
        .transpose()?;
    Ok(line_page_json(
        json!({ "session_id": session_id }),
        &rows,
        has_more,
        query.before_id.is_some(),
        total,
        older,
    ))
}

pub(in crate::http) fn line_page_json(
    mut extra: Value,
    lines: &[crate::db::LineRow],
    has_older: bool,
    has_newer: bool,
    total: Option<i64>,
    older: Option<i64>,
) -> Value {
    extra["ok"] = json!(true);
    extra["has_more"] = json!(has_older);
    extra["has_older"] = json!(has_older);
    extra["has_newer"] = json!(has_newer);
    extra["lines"] = json!(lines.iter().map(line_json).collect::<Vec<_>>());
    if let Some(total) = total {
        extra["total"] = json!(total);
    }
    if let Some(older) = older {
        extra["older"] = json!(older);
    }
    extra
}

pub(in crate::http) fn render_log(app: &App, id: i64) -> Result<String, ApiError> {
    let db = app.db();
    let Some(session) = db
        .session(id)
        .map_err(|err| ApiError::internal(err.to_string()))?
    else {
        return Err(ApiError::bad(format!("会话 {id} 不存在")));
    };
    let lines = db
        .all_lines(id)
        .map_err(|err| ApiError::internal(err.to_string()))?;
    let mut out = String::new();
    out.push_str(&format!("# uart-daemon session {id}\n"));
    out.push_str(&format!("# device: {}\n", session.device));
    out.push_str(&format!(
        "# frame: {} {} flow={} dtr={} rts={}\n",
        session.baud,
        session.frame(),
        session.flow,
        session.dtr as u8,
        session.rts as u8,
    ));
    out.push_str(&format!(
        "# started: {}  wall_ns={}  mono_ns={}\n",
        format_local_ns(session.started_wall_ns),
        session.started_wall_ns,
        session.started_mono_ns,
    ));
    match (session.ended_wall_ns, session.ended_mono_ns) {
        (Some(wall), Some(mono)) => {
            out.push_str(&format!(
                "# ended: {}  wall_ns={wall}  mono_ns={mono}\n",
                format_local_ns(wall)
            ));
        }
        _ => out.push_str("# ended: (仍在记录或未正常结束)\n"),
    }
    out.push_str(
        "# 顺序以 chunk id / 行 id 为准。wall 是墙上时钟，可能被 NTP 改写；mono 用来量间隔。\n",
    );
    out.push_str("# 行文本是有损 UTF-8。原始字节在 chunks，内容区间是 [start_off, end_off)，不含换行字节。\n");
    out.push_str("# 格式：[本地时间] DIR start_chunk:start_off..end_chunk:end_off text\n");
    out.push_str("# DIR 带 * 表示没等到换行就被切开。\n");
    for line in lines {
        let mark = if line.broken { "*" } else { "" };
        let dir = match line.dir {
            Dir::Rx => "RX",
            Dir::Tx => "TX",
        };
        out.push_str(&format!(
            "[{}] {dir}{mark} {}:{}..{}:{} {}\n",
            format_local_ns(line.start_wall_ns),
            line.start_chunk_id,
            line.start_off,
            line.end_chunk_id,
            line.end_off,
            one_line(&line.text),
        ));
    }
    Ok(out)
}

pub(in crate::http) fn one_line(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '\0' => out.push_str("\\0"),
            '\n' | '\r' => out.push(' '),
            ch => out.push(ch),
        }
    }
    out
}

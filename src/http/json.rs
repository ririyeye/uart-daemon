//! 把会话、字节和文本行编成 JSON。

use base64::Engine;
use serde_json::{json, Value};

use crate::app::Backlog;
use crate::bus::{ChunkMsg, SessionNote};
use crate::db::{ChunkRow, LineRow, SessionRow};

pub(in crate::http) fn session_json(
    row: &SessionRow,
    active: bool,
    rx_bytes: u64,
    tx_bytes: u64,
    last_rx_wall_ns: Option<i64>,
) -> Value {
    json!({
        "id": row.id,
        "device": row.device,
        "device_path": crate::ports::resolved_device(&row.device),
        "baud": row.baud,
        "data_bits": row.data_bits,
        "parity": row.parity,
        "stop_bits": row.stop_bits,
        "flow": row.flow,
        "dtr": row.dtr,
        "rts": row.rts,
        "frame": row.frame(),
        "started_wall_ns": row.started_wall_ns.to_string(),
        "started_mono_ns": row.started_mono_ns.to_string(),
        "ended_wall_ns": row.ended_wall_ns.map(|v| v.to_string()),
        "ended_mono_ns": row.ended_mono_ns.map(|v| v.to_string()),
        "rx_bytes": rx_bytes,
        "tx_bytes": tx_bytes,
        "active": active,
        "last_rx_wall_ns": last_rx_wall_ns.map(|v| v.to_string()),
    })
}

pub(in crate::http) fn chunk_json(row: &ChunkRow) -> Value {
    json!({
        "id": row.id,
        "session_id": row.session_id,
        "dir": row.dir.as_str(),
        "ts_wall_ns": row.ts_wall_ns.to_string(),
        "ts_mono_ns": row.ts_mono_ns.to_string(),
        "len": row.data.len(),
        "b64": base64::engine::general_purpose::STANDARD.encode(&row.data),
        "source": row.source,
    })
}

pub(in crate::http) fn line_json(row: &LineRow) -> Value {
    json!({
        "id": row.id,
        "session_id": row.session_id,
        "dir": row.dir.as_str(),
        "text": row.text,
        "start_wall_ns": row.start_wall_ns.to_string(),
        "end_wall_ns": row.end_wall_ns.to_string(),
        "start_mono_ns": row.start_mono_ns.to_string(),
        "end_mono_ns": row.end_mono_ns.to_string(),
        "start_chunk_id": row.start_chunk_id,
        "end_chunk_id": row.end_chunk_id,
        "start_off": row.start_off,
        "end_off": row.end_off,
        "break_chunk_id": row.break_chunk_id,
        "break_off": row.break_off,
        "broken": row.broken,
    })
}

pub(in crate::http) fn backlog_json(backlog: &Backlog) -> Value {
    let session = backlog.session.as_ref().map(|row| {
        session_json(
            row,
            backlog.active_session_id == Some(row.id),
            backlog.rx_bytes,
            backlog.tx_bytes,
            backlog.last_rx_wall_ns,
        )
    });
    let active_sessions: Vec<Value> = backlog
        .active_sessions
        .iter()
        .map(|item| {
            session_json(
                &item.session,
                true,
                item.rx_bytes,
                item.tx_bytes,
                item.last_rx_wall_ns,
            )
        })
        .collect();
    json!({
        "t": "backlog",
        "reset": true,
        "active_session_id": backlog.active_session_id,
        "active_sessions": active_sessions,
        "device": backlog.device,
        "show_marker": backlog.show_marker,
        "history_has_more": backlog.history_has_more,
        "lines_have_more": backlog.lines_have_more,
        "history_lines": backlog.history_lines.iter().map(line_json).collect::<Vec<_>>(),
        "session": session,
        "truncated": backlog.truncated,
        "base_offset": backlog.base_offset,
        "chunks": backlog.chunks.iter().map(chunk_json).collect::<Vec<_>>(),
        "lines": backlog.lines.iter().map(line_json).collect::<Vec<_>>(),
    })
}

pub(in crate::http) fn chunk_event_json(chunk: &ChunkMsg) -> String {
    json!({
        "t": "chunk",
        "id": chunk.id,
        "session_id": chunk.session_id,
        "dir": chunk.dir.as_str(),
        "ts_wall_ns": chunk.ts_wall_ns.to_string(),
        "ts_mono_ns": chunk.ts_mono_ns.to_string(),
        "len": chunk.data.len(),
        "b64": base64::engine::general_purpose::STANDARD.encode(chunk.data.as_ref()),
        "source": chunk.source.as_deref(),
    })
    .to_string()
}

pub(in crate::http) fn lines_event_json(session_id: i64, lines: &[&LineRow]) -> String {
    json!({
        "t": "lines",
        "session_id": session_id,
        "lines": lines.iter().copied().map(line_json).collect::<Vec<_>>(),
    })
    .to_string()
}

pub(in crate::http) fn session_event_json(note: &SessionNote) -> String {
    let session = note.session.as_ref().map(|row| {
        session_json(
            row,
            note.active,
            row.rx_bytes.max(0) as u64,
            row.tx_bytes.max(0) as u64,
            None,
        )
    });
    json!({
        "t": "session",
        "active": note.active,
        "error": note.error,
        "session": session,
    })
    .to_string()
}

pub(in crate::http) fn error_text(message: &str) -> String {
    json!({"t": "error", "message": message}).to_string()
}

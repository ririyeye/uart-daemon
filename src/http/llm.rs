//! 给程序和 LLM 用的串口控制接口。

use axum::body::Bytes;
use axum::extract::{Query, State};
use axum::Json;
use serde_json::{json, Value};

use super::error::{blocking, ApiError};
use super::types::{
    decode_b64, CloseQuery, LlmReadQuery, LlmSend, LlmStart, LlmStop, OpenBody, SessionQuery,
    LLM_DEFAULT_DEVICE,
};
use crate::app::{ActiveSession, App};
use crate::db::{LineRow, SessionRow};
use crate::ports::{normalize_device, same_device};
use crate::timeutil::format_local_ns;

pub(in crate::http) async fn llm_help() -> Json<Value> {
    Json(json!({
        "ok": true,
        "summary": format!("控制本机串口，支持同时采集多个串口。调试口默认 {LLM_DEFAULT_DEVICE}，115200 8N1，DTR/RTS 拉低。发送命令默认在末尾补 CR；打开多个串口时请用 device 或 session_id 指定目标。"),
        "commands": [
            {"method": "GET", "path": "/api/llm/status", "use": "全部活跃串口列表及当前焦点状态；可带 ?device= 或 ?session_id= 查指定串口"},
            {"method": "GET", "path": "/api/llm/ports", "use": "现在能看到的串口（含各串口是否使用中）"},
            {"method": "POST", "path": "/api/llm/start", "body": {"device": LLM_DEFAULT_DEVICE, "baud": 115200}, "use": format!("打开串口并开始记录（不会关闭其他串口）。不填 device 时用 {LLM_DEFAULT_DEVICE}")},
            {"method": "POST", "path": "/api/llm/stop", "body": {"device": LLM_DEFAULT_DEVICE}, "use": "关闭指定串口（支持 body/query 传 device 或 session_id）；不传参数则关闭全部串口"},
            {"method": "POST", "path": "/api/llm/send", "body": {"device": LLM_DEFAULT_DEVICE, "command": "ll", "wait_ms": 800, "n": 40}, "use": "发送一条命令。默认补 CR，等一小段时间后把该串口新出现的行一起返回；多串口同时打开时需填 device 或 session_id"},
            {"method": "GET", "path": "/api/llm/lines?n=50&device=/dev/ttyUSB0", "use": "指定串口（或当前焦点串口）最新的 n 行文本"},
            {"method": "GET", "path": "/api/llm/history?n=50&before_id=123&device=/dev/ttyUSB0", "use": "按写入顺序往前翻。before_id 用上一页最小的 id，省略则从最新开始"},
            {"method": "GET", "path": "/api/reg/sessions", "use": "列出基带寄存器 FSM 追踪会话"},
            {"method": "GET", "path": "/api/reg/frames?session_id=1&limit=100", "use": "按时间/状态/脏页筛选寄存器追踪帧元数据"},
            {"method": "GET", "path": "/api/reg/snapshot?ts_wall_ns=...&page=8", "use": "还原任意帧或时刻的完整 16 页（或单页）基带寄存器值"},
            {"method": "GET", "path": "/api/reg/diff?from_frame_id=1&to_frame_id=10", "use": "对比两个帧/时刻还原后的全部寄存器差异"},
            {"method": "GET", "path": "/api/reg/history?addr=0xE6C", "use": "追踪单个寄存器在时间线上的变化曲线"}
        ]
    }))
}

pub(in crate::http) async fn llm_status(
    State(app): State<App>,
    Query(query): Query<SessionQuery>,
) -> Result<Json<Value>, ApiError> {
    let app2 = app.clone();
    let value =
        blocking(move || llm_status_value_for(&app2, query.device, query.session_id)).await?;
    Ok(Json(value))
}

pub(in crate::http) async fn llm_start(
    State(app): State<App>,
    Json(body): Json<LlmStart>,
) -> Result<Json<Value>, ApiError> {
    let device = body
        .device
        .filter(|device| !device.trim().is_empty())
        .unwrap_or_else(|| LLM_DEFAULT_DEVICE.into());
    let cfg = OpenBody {
        device,
        baud: body.baud,
        data_bits: body.data_bits,
        parity: body.parity,
        stop_bits: body.stop_bits,
        flow: body.flow,
        dtr: body.dtr,
        rts: body.rts,
        exclusive: body.exclusive,
    }
    .into_config()?;
    let baud = cfg.baud;
    let opened_device = normalize_device(&cfg.device);
    let app2 = app.clone();
    let device_for_check = opened_device.clone();
    let already = blocking(move || {
        let status = app2
            .status()
            .map_err(|err| ApiError::internal(err.to_string()))?;
        let same = status.sessions.iter().any(|item| {
            same_device(&item.session.device, &device_for_check) && item.session.baud == baud as i64
        });
        Ok(same)
    })
    .await?;
    if !already {
        let app2 = app.clone();
        blocking(move || app2.open(cfg).map(|_| ()).map_err(ApiError::bad)).await?;
    }
    let app2 = app.clone();
    let value = blocking(move || llm_status_value_for(&app2, Some(opened_device), None)).await?;
    Ok(Json(value))
}

pub(in crate::http) async fn llm_stop(
    State(app): State<App>,
    Query(query): Query<CloseQuery>,
    body: Bytes,
) -> Result<Json<Value>, ApiError> {
    let stop: LlmStop = if body.iter().all(|b| b.is_ascii_whitespace()) {
        LlmStop::default()
    } else {
        serde_json::from_slice(&body)
            .map_err(|err| ApiError::bad(format!("请求体 JSON 无效: {err}")))?
    };
    let session_id = stop.session_id.or(query.session_id);
    let device = stop.device.or(query.device);
    let app2 = app.clone();
    let device_for_close = device.clone();
    blocking(move || {
        app2.close_target(session_id, device_for_close.as_deref())
            .map_err(ApiError::bad)
    })
    .await?;
    let app2 = app.clone();
    let value = blocking(move || llm_status_value_for(&app2, device, session_id)).await?;
    Ok(Json(value))
}

pub(in crate::http) async fn llm_send(
    State(app): State<App>,
    Json(body): Json<LlmSend>,
) -> Result<Json<Value>, ApiError> {
    let data = llm_command_bytes(&body)?;
    let wait_ms = body.wait_ms.unwrap_or(800).min(5_000);
    let n = body.n.unwrap_or(40).clamp(1, 200);
    let device = body
        .device
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(normalize_device);
    let session_id = body.session_id;
    let app2 = app.clone();
    let device_before = device.clone();
    let (target_session_id, before) =
        blocking(move || llm_newest_line_id(&app2, device_before, session_id)).await?;
    let written = app
        .write_target(&data, "llm", session_id, device.as_deref())
        .map_err(|message| {
            if message.contains("未打开") {
                ApiError::conflict(message)
            } else {
                ApiError::bad(message)
            }
        })?;
    if wait_ms > 0 {
        tokio::time::sleep(std::time::Duration::from_millis(wait_ms)).await;
    }
    let app2 = app.clone();
    let value = blocking(move || {
        llm_lines_after(
            &app2,
            device,
            session_id.or(target_session_id),
            before,
            n,
            written,
        )
    })
    .await?;
    Ok(Json(value))
}

pub(in crate::http) async fn llm_lines(
    State(app): State<App>,
    Query(query): Query<LlmReadQuery>,
) -> Result<Json<Value>, ApiError> {
    let n = llm_line_count(query.n, query.limit);
    let app2 = app.clone();
    let device = query.device.clone();
    let session_id = query.session_id;
    let value = blocking(move || {
        let target = llm_target(&app2, device, session_id)?;
        let Some(session) = target.session.as_ref() else {
            return Ok(llm_line_page(&target, Vec::new(), false));
        };
        let mut rows = app2
            .db()
            .lines_tail(session.id, n + 1)
            .map_err(|err| ApiError::internal(err.to_string()))?;
        let has_more = rows.len() > n;
        if has_more {
            rows.remove(0);
        }
        Ok(llm_line_page(&target, rows, has_more))
    })
    .await?;
    Ok(Json(value))
}

pub(in crate::http) async fn llm_history(
    State(app): State<App>,
    Query(query): Query<LlmReadQuery>,
) -> Result<Json<Value>, ApiError> {
    let n = llm_line_count(query.n, query.limit);
    let app2 = app.clone();
    let device = query.device.clone();
    let session_id = query.session_id;
    let before_id = query.before_id;
    let value = blocking(move || {
        let target = llm_target(&app2, device, session_id)?;
        if target.device.is_empty() {
            return Ok(llm_line_page(&target, Vec::new(), false));
        }
        let page = app2
            .db()
            .history_lines(&target.device, before_id, None, n)
            .map_err(|err| ApiError::internal(err.to_string()))?;
        Ok(llm_line_page(&target, page.lines, page.has_more))
    })
    .await?;
    Ok(Json(value))
}

pub(in crate::http) fn llm_line_count(n: Option<usize>, limit: Option<usize>) -> usize {
    n.or(limit).unwrap_or(50).clamp(1, 500)
}

#[allow(dead_code)]
pub(in crate::http) fn llm_status_value(app: &App) -> Result<Value, ApiError> {
    llm_status_value_for(app, None, None)
}

pub(in crate::http) fn llm_status_value_for(
    app: &App,
    device: Option<String>,
    session_id: Option<i64>,
) -> Result<Value, ApiError> {
    let target = llm_target(app, device.clone(), session_id)?;
    let status = app
        .status()
        .map_err(|err| ApiError::internal(err.to_string()))?;
    let active_item = target.session.as_ref().and_then(|row| {
        status
            .sessions
            .iter()
            .find(|item| item.session.id == row.id)
    });
    let (rx_bytes, tx_bytes, last_rx_wall_ns) = match active_item {
        Some(item) => (item.rx_bytes, item.tx_bytes, item.last_rx_wall_ns),
        None => (0, 0, None),
    };
    let focused_error = if device.is_some() || session_id.is_some() {
        status
            .errors
            .iter()
            .rev()
            .find(|(d, _)| same_device(d, &target.device))
            .map(|(_, msg)| msg.clone())
    } else {
        status.error.clone()
    };
    let sessions: Vec<Value> = status
        .sessions
        .iter()
        .map(llm_active_session_json)
        .collect();
    Ok(json!({
        "ok": true,
        "active": target.active,
        "error": focused_error,
        "device": target.session.as_ref().map(|row| row.device.clone()).unwrap_or(target.device),
        "session_id": target.session.as_ref().map(|row| row.id),
        "baud": target.session.as_ref().map(|row| row.baud),
        "frame": target.session.as_ref().map(|row| row.frame()),
        "rx_bytes": rx_bytes,
        "tx_bytes": tx_bytes,
        "last_rx_wall_ns": last_rx_wall_ns.map(|value| value.to_string()),
        "sessions": sessions,
    }))
}

fn llm_active_session_json(item: &ActiveSession) -> Value {
    json!({
        "device": item.session.device,
        "session_id": item.session.id,
        "baud": item.session.baud,
        "frame": item.session.frame(),
        "rx_bytes": item.rx_bytes,
        "tx_bytes": item.tx_bytes,
        "last_rx_wall_ns": item.last_rx_wall_ns.map(|value| value.to_string()),
    })
}

pub(in crate::http) fn llm_newest_line_id(
    app: &App,
    device: Option<String>,
    session_id: Option<i64>,
) -> Result<(Option<i64>, i64), ApiError> {
    let status = app
        .status()
        .map_err(|err| ApiError::internal(err.to_string()))?;
    let active = if let Some(id) = session_id {
        status.sessions.iter().find(|item| item.session.id == id)
    } else if let Some(ref dev) = device {
        status
            .sessions
            .iter()
            .rev()
            .find(|item| same_device(&item.session.device, dev))
    } else if status.sessions.len() == 1 {
        status.sessions.first()
    } else {
        None
    };
    let Some(item) = active else {
        return Ok((None, 0));
    };
    let rows = app
        .db()
        .lines_tail(item.session.id, 1)
        .map_err(|err| ApiError::internal(err.to_string()))?;
    Ok((
        Some(item.session.id),
        rows.last().map(|line| line.id).unwrap_or(0),
    ))
}

pub(in crate::http) fn llm_lines_after(
    app: &App,
    device: Option<String>,
    session_id: Option<i64>,
    before: i64,
    n: usize,
    written: usize,
) -> Result<Value, ApiError> {
    let target = llm_target(app, device, session_id)?;
    let rows = if let Some(session) = target.session.as_ref() {
        let mut rows = app
            .db()
            .lines_tail(session.id, n.max(200))
            .map_err(|err| ApiError::internal(err.to_string()))?;
        rows.retain(|line| line.id > before);
        if rows.len() > n {
            rows.drain(0..rows.len() - n);
        }
        rows
    } else {
        Vec::new()
    };
    let mut value = llm_line_page(&target, rows, false);
    value["bytes"] = json!(written);
    Ok(value)
}

pub(in crate::http) struct LlmFocus {
    pub(in crate::http) device: String,
    pub(in crate::http) session: Option<SessionRow>,
    pub(in crate::http) active: bool,
}

pub(in crate::http) fn llm_target(
    app: &App,
    device: Option<String>,
    session_id: Option<i64>,
) -> Result<LlmFocus, ApiError> {
    let status = app
        .status()
        .map_err(|err| ApiError::internal(err.to_string()))?;
    let db = app.db();
    if let Some(id) = session_id {
        let session = db
            .session(id)
            .map_err(|err| ApiError::internal(err.to_string()))?
            .ok_or_else(|| ApiError::bad(format!("会话 {id} 不存在")))?;
        let active = status
            .sessions
            .iter()
            .any(|item| item.session.id == session.id);
        let device = session.device.clone();
        return Ok(LlmFocus {
            device,
            session: Some(session),
            active,
        });
    }
    if let Some(device) = device.filter(|value| !value.trim().is_empty()) {
        let device = normalize_device(&device);
        let live = status
            .sessions
            .iter()
            .rev()
            .find(|item| same_device(&item.session.device, &device))
            .map(|item| item.session.clone());
        let active = live.is_some();
        let session = match live {
            Some(row) => Some(row),
            None => db
                .latest_session_for_device(&device)
                .map_err(|err| ApiError::internal(err.to_string()))?,
        };
        return Ok(LlmFocus {
            device,
            session,
            active,
        });
    }
    if let Some(session) = status.session.clone() {
        let device = session.device.clone();
        return Ok(LlmFocus {
            device,
            session: Some(session),
            active: status.active,
        });
    }
    if let Some(saved) = db
        .load_last_port()
        .map_err(|err| ApiError::internal(err.to_string()))?
    {
        let session = db
            .latest_session_for_device(&saved.device)
            .map_err(|err| ApiError::internal(err.to_string()))?;
        return Ok(LlmFocus {
            device: saved.device,
            session,
            active: false,
        });
    }
    if let Some(id) = status.latest_id {
        if let Some(session) = db
            .session(id)
            .map_err(|err| ApiError::internal(err.to_string()))?
        {
            let device = session.device.clone();
            return Ok(LlmFocus {
                device,
                session: Some(session),
                active: false,
            });
        }
    }
    Ok(LlmFocus {
        device: LLM_DEFAULT_DEVICE.into(),
        session: None,
        active: false,
    })
}

pub(in crate::http) fn llm_line_page(
    target: &LlmFocus,
    rows: Vec<LineRow>,
    has_more: bool,
) -> Value {
    let text = rows
        .iter()
        .map(|line| format!("{} {}", line.dir.as_str(), line.text))
        .collect::<Vec<_>>()
        .join("\n");
    json!({
        "ok": true,
        "active": target.active,
        "device": target.device,
        "session_id": target.session.as_ref().map(|row| row.id),
        "has_more": has_more,
        "next_before": rows.first().map(|line| line.id),
        "lines": rows.iter().map(llm_line).collect::<Vec<_>>(),
        "text": text,
    })
}

pub(in crate::http) fn llm_line(row: &LineRow) -> Value {
    json!({
        "id": row.id,
        "session_id": row.session_id,
        "dir": row.dir.as_str(),
        "time": format_local_ns(row.end_wall_ns),
        "text": row.text,
    })
}

pub(in crate::http) fn llm_command_bytes(body: &LlmSend) -> Result<Vec<u8>, ApiError> {
    if let Some(b64) = &body.b64 {
        if body.command.is_some() || body.text.is_some() {
            return Err(ApiError::bad("b64 不能和 command、text 一起用"));
        }
        return decode_b64(b64).map_err(ApiError::bad);
    }
    let text = body
        .command
        .as_deref()
        .or(body.text.as_deref())
        .map(|text| text.trim_end_matches('\0'))
        .filter(|text| !text.is_empty())
        .ok_or_else(|| ApiError::bad("需要 command、text 或 b64"))?;
    let mut data = text.as_bytes().to_vec();
    if data.ends_with(b"\n") || data.ends_with(b"\r") {
        return Ok(data);
    }
    match body.eol.as_str() {
        "none" => {}
        "lf" => data.push(b'\n'),
        "crlf" => data.extend_from_slice(b"\r\n"),
        _ => data.push(b'\r'),
    }
    if data.is_empty() {
        return Err(ApiError::bad("没有要发送的内容"));
    }
    if data.len() > crate::capture::MAX_WRITE {
        return Err(ApiError::bad("单次发送超过 1MB"));
    }
    Ok(data)
}

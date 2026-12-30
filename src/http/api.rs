//! 网页用的 REST 接口。

use std::collections::HashMap;

use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::header;
use axum::response::Response;
use axum::Json;
use serde_json::{json, Value};

use super::error::{blocking, ApiError};
use super::json::session_json;
use super::query::{load_chunks, load_lines, render_log};
use super::types::{
    ChunkQuery, CloseQuery, LimitQuery, LineQuery, OpenBody, SessionQuery, WriteBody,
};
use crate::app::App;
use crate::db::SavedPort;
use crate::ports::{normalize_device, same_device, PortInfo};

pub(in crate::http) async fn health() -> Json<Value> {
    Json(json!({
        "ok": true,
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

pub(in crate::http) async fn ports(State(app): State<App>) -> Result<Json<Value>, ApiError> {
    blocking(move || {
        let listed = crate::ports::list_ports();
        let active = app.active_devices();
        let saved = app.db().list_saved_ports().unwrap_or_default();
        Ok(Json(port_list(listed, &active, &saved)))
    })
    .await
}

pub(in crate::http) fn port_list(
    mut listed: Vec<PortInfo>,
    active: &[String],
    saved: &[SavedPort],
) -> Value {
    let mut active_paths: Vec<String> = Vec::with_capacity(active.len());
    for device in active {
        let real = crate::ports::resolved_device(device);
        if let Some(port) = listed.iter_mut().find(|port| {
            port.path == real || port.path == *device || same_device(&port.path, device)
        }) {
            port.label = format!("{}  · 使用中", port.name);
            active_paths.push(port.path.clone());
        } else {
            let norm = normalize_device(device);
            let name = crate::ports::display_name(device);
            listed.insert(
                0,
                PortInfo {
                    name: name.clone(),
                    path: norm.clone(),
                    label: format!("{name}  · 当前"),
                },
            );
            active_paths.push(norm);
        }
    }
    json!({
        "ok": true,
        "ports": listed.into_iter().map(|port| {
            let is_active = active_paths.iter().any(|path| same_device(path, &port.path));
            let mut item = json!({
                "name": port.name,
                "path": port.path,
                "label": port.label,
                "active": is_active,
            });
            if let Some(row) = saved.iter().find(|row| same_device(&row.device, &port.path)) {
                item["baud"] = json!(row.baud);
                item["data_bits"] = json!(row.data_bits);
                item["parity"] = json!(row.parity);
                item["stop_bits"] = json!(row.stop_bits);
                item["flow"] = json!(row.flow);
                item["dtr"] = json!(row.dtr);
                item["rts"] = json!(row.rts);
            }
            item
        }).collect::<Vec<_>>(),
    })
}

pub(in crate::http) async fn get_session(
    State(app): State<App>,
    Query(query): Query<SessionQuery>,
) -> Result<Json<Value>, ApiError> {
    let app2 = app.clone();
    let status = blocking(move || {
        app2.status()
            .map_err(|err| ApiError::internal(err.to_string()))
    })
    .await?;
    let sessions: Vec<Value> = status
        .sessions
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
    let device_filter = query
        .device
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(normalize_device);
    let selected = if let Some(id) = query.session_id {
        status.sessions.iter().find(|item| item.session.id == id)
    } else if let Some(ref dev) = device_filter {
        status
            .sessions
            .iter()
            .rev()
            .find(|item| same_device(&item.session.device, dev))
    } else {
        status.sessions.last()
    };
    let session = selected.map(|item| {
        session_json(
            &item.session,
            true,
            item.rx_bytes,
            item.tx_bytes,
            item.last_rx_wall_ns,
        )
    });
    let active = selected.is_some();
    let error = if let Some(ref dev) = device_filter {
        status
            .errors
            .iter()
            .rev()
            .find(|(d, _)| same_device(d, dev))
            .map(|(_, message)| message.clone())
    } else {
        status.error.clone()
    };
    let errors: serde_json::Map<String, Value> = status
        .errors
        .into_iter()
        .map(|(dev, msg)| (dev, Value::String(msg)))
        .collect();
    Ok(Json(json!({
        "ok": true,
        "active": active,
        "error": error,
        "errors": errors,
        "session": session,
        "sessions": sessions,
        "latest_id": status.latest_id,
    })))
}

pub(in crate::http) async fn open_session(
    State(app): State<App>,
    Json(body): Json<OpenBody>,
) -> Result<Json<Value>, ApiError> {
    let cfg = body.into_config()?;
    let app2 = app.clone();
    let session = blocking(move || app2.open(cfg).map_err(ApiError::bad)).await?;
    Ok(Json(json!({
        "ok": true,
        "session": session_json(&session, true, 0, 0, None),
    })))
}

pub(in crate::http) async fn close_session(
    State(app): State<App>,
    Query(query): Query<CloseQuery>,
) -> Result<Json<Value>, ApiError> {
    let app2 = app.clone();
    blocking(move || {
        app2.close_target(query.session_id, query.device.as_deref())
            .map_err(ApiError::conflict)
    })
    .await?;
    Ok(Json(json!({"ok": true})))
}

pub(in crate::http) async fn write_bytes(
    State(app): State<App>,
    Json(body): Json<WriteBody>,
) -> Result<Json<Value>, ApiError> {
    let data = body.decode()?;
    let source = body.source.unwrap_or_else(|| "api".into());
    let bytes = app
        .write_target(&data, &source, body.session_id, body.device.as_deref())
        .map_err(|message| {
            if message.contains("未打开") {
                ApiError::conflict(message)
            } else {
                ApiError::bad(message)
            }
        })?;
    Ok(Json(json!({"ok": true, "bytes": bytes})))
}

pub(in crate::http) async fn sessions(
    State(app): State<App>,
    Query(query): Query<LimitQuery>,
) -> Result<Json<Value>, ApiError> {
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let app2 = app.clone();
    let (active, rows) = blocking(move || {
        let status = app2
            .status()
            .map_err(|err| ApiError::internal(err.to_string()))?;
        let rows = app2
            .db()
            .list_sessions(limit)
            .map_err(|err| ApiError::internal(err.to_string()))?;
        Ok((status.sessions, rows))
    })
    .await?;
    let active_map: HashMap<i64, (u64, u64, Option<i64>)> = active
        .into_iter()
        .map(|item| {
            (
                item.session.id,
                (item.rx_bytes, item.tx_bytes, item.last_rx_wall_ns),
            )
        })
        .collect();
    let sessions = rows
        .iter()
        .map(|row| {
            if let Some(&(rx_bytes, tx_bytes, last_rx)) = active_map.get(&row.id) {
                session_json(row, true, rx_bytes, tx_bytes, last_rx)
            } else {
                session_json(
                    row,
                    false,
                    row.rx_bytes.max(0) as u64,
                    row.tx_bytes.max(0) as u64,
                    None,
                )
            }
        })
        .collect::<Vec<_>>();
    Ok(Json(json!({"ok": true, "sessions": sessions})))
}

pub(in crate::http) async fn chunks(
    State(app): State<App>,
    Query(query): Query<ChunkQuery>,
) -> Result<Json<Value>, ApiError> {
    let app2 = app.clone();
    let window = blocking(move || load_chunks(&app2, &query)).await?;
    Ok(Json(window))
}

pub(in crate::http) async fn lines(
    State(app): State<App>,
    Query(query): Query<LineQuery>,
) -> Result<Json<Value>, ApiError> {
    let app2 = app.clone();
    let payload = blocking(move || load_lines(&app2, &query)).await?;
    Ok(Json(payload))
}

pub(in crate::http) async fn log_txt(
    State(app): State<App>,
    Path(id): Path<i64>,
) -> Result<Response, ApiError> {
    let app2 = app.clone();
    let text = blocking(move || render_log(&app2, id)).await?;
    Response::builder()
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .header(
            header::CONTENT_DISPOSITION,
            format!("attachment; filename=\"uart-session-{id}.log\""),
        )
        .body(Body::from(text))
        .map_err(|err| ApiError::internal(err.to_string()))
}

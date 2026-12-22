//! 网页用的 REST 接口。

use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::header;
use axum::response::Response;
use axum::Json;
use serde_json::{json, Value};

use super::error::{blocking, ApiError};
use super::json::session_json;
use super::query::{load_chunks, load_lines, render_log};
use super::types::{ChunkQuery, CloseQuery, LimitQuery, LineQuery, OpenBody, WriteBody};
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
        let active = app.active_device();
        let saved = app.db().list_saved_ports().unwrap_or_default();
        Ok(Json(port_list(listed, active.as_deref(), &saved)))
    })
    .await
}

pub(in crate::http) fn port_list(
    mut listed: Vec<PortInfo>,
    active: Option<&str>,
    saved: &[SavedPort],
) -> Value {
    if let Some(device) = active {
        let real = crate::ports::resolved_device(device);
        if let Some(port) = listed
            .iter_mut()
            .find(|port| port.path == real || port.path == device)
        {
            port.label = format!("{}  · 使用中", port.name);
        } else {
            let name = crate::ports::display_name(device);
            listed.insert(
                0,
                PortInfo {
                    name: name.clone(),
                    path: normalize_device(device),
                    label: format!("{name}  · 当前"),
                },
            );
        }
    }
    json!({
        "ok": true,
        "ports": listed.into_iter().map(|port| {
            let mut item = json!({
                "name": port.name,
                "path": port.path,
                "label": port.label,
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

pub(in crate::http) async fn get_session(State(app): State<App>) -> Result<Json<Value>, ApiError> {
    let app2 = app.clone();
    let status = blocking(move || {
        app2.status()
            .map_err(|err| ApiError::internal(err.to_string()))
    })
    .await?;
    let session = status.session.as_ref().map(|row| {
        session_json(
            row,
            true,
            status.rx_bytes,
            status.tx_bytes,
            status.last_rx_wall_ns,
        )
    });
    Ok(Json(json!({
        "ok": true,
        "active": status.active,
        "error": status.error,
        "session": session,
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
        app2.close_if_current(query.session_id)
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
    let bytes = app.write(&data, &source).map_err(|message| {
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
    let (active_id, rows) = blocking(move || {
        let status = app2
            .status()
            .map_err(|err| ApiError::internal(err.to_string()))?;
        let rows = app2
            .db()
            .list_sessions(limit)
            .map_err(|err| ApiError::internal(err.to_string()))?;
        Ok((status.session.map(|row| row.id), rows))
    })
    .await?;
    let sessions = rows
        .iter()
        .map(|row| {
            session_json(
                row,
                active_id == Some(row.id),
                row.rx_bytes.max(0) as u64,
                row.tx_bytes.max(0) as u64,
                None,
            )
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

use axum::body::Body;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use base64::Engine;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::broadcast;

use crate::app::{App, Backlog, BacklogTarget};
use crate::bus::{ChunkMsg, LiveEvent, SessionNote};
use crate::config::PortConfig;
use crate::db::{ChunkRow, LineRow, SavedPort, SessionRow};
use crate::linebuf::Dir;
use crate::ports::{normalize_device, same_device, PortInfo};
use crate::timeutil::format_local_ns;

const LLM_DEFAULT_DEVICE: &str = if cfg!(windows) {
    "COM1"
} else {
    "/dev/ttyUSB0"
};

pub fn router(app: App) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/style.css", get(css))
        .route("/app.js", get(js))
        .route("/vendor/xterm.css", get(xterm_css))
        .route("/vendor/xterm.min.js", get(xterm_js))
        .route("/vendor/addon-fit.min.js", get(fit_js))
        .route("/api/health", get(health))
        .route("/api/ports", get(ports))
        .route(
            "/api/session",
            get(get_session).post(open_session).delete(close_session),
        )
        .route("/api/write", axum::routing::post(write_bytes))
        .route("/api/sessions", get(sessions))
        .route("/api/sessions/:id/log.txt", get(log_txt))
        .route("/api/chunks", get(chunks))
        .route("/api/lines", get(lines))
        .route("/api/llm", get(llm_help))
        .route("/api/llm/status", get(llm_status))
        .route("/api/llm/ports", get(ports))
        .route("/api/llm/start", axum::routing::post(llm_start))
        .route("/api/llm/stop", axum::routing::post(llm_stop))
        .route("/api/llm/send", axum::routing::post(llm_send))
        .route("/api/llm/lines", get(llm_lines))
        .route("/api/llm/history", get(llm_history))
        .route("/ws", get(ws))
        .with_state(app)
}

fn page(body: &'static str, content_type: &'static str) -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, content_type),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        body,
    )
}

async fn index() -> impl IntoResponse {
    page(
        include_str!("../web/index.html"),
        "text/html; charset=utf-8",
    )
}
async fn css() -> impl IntoResponse {
    page(include_str!("../web/style.css"), "text/css; charset=utf-8")
}
async fn js() -> impl IntoResponse {
    page(
        include_str!("../web/app.js"),
        "text/javascript; charset=utf-8",
    )
}
async fn xterm_css() -> impl IntoResponse {
    page(
        include_str!("../web/vendor/xterm.css"),
        "text/css; charset=utf-8",
    )
}
async fn xterm_js() -> impl IntoResponse {
    page(
        include_str!("../web/vendor/xterm.min.js"),
        "text/javascript; charset=utf-8",
    )
}
async fn fit_js() -> impl IntoResponse {
    page(
        include_str!("../web/vendor/addon-fit.min.js"),
        "text/javascript; charset=utf-8",
    )
}

async fn health() -> Json<Value> {
    Json(json!({
        "ok": true,
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

async fn ports(State(app): State<App>) -> Result<Json<Value>, ApiError> {
    blocking(move || {
        let listed = crate::ports::list_ports();
        let active = app.active_device();
        let saved = app.db().list_saved_ports().unwrap_or_default();
        Ok(Json(port_list(listed, active.as_deref(), &saved)))
    })
    .await
}

fn port_list(mut listed: Vec<PortInfo>, active: Option<&str>, saved: &[SavedPort]) -> Value {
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

async fn get_session(State(app): State<App>) -> Result<Json<Value>, ApiError> {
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

async fn open_session(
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

#[derive(Deserialize)]
struct CloseQuery {
    session_id: Option<i64>,
}

async fn close_session(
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

async fn write_bytes(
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

async fn sessions(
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

async fn chunks(
    State(app): State<App>,
    Query(query): Query<ChunkQuery>,
) -> Result<Json<Value>, ApiError> {
    let app2 = app.clone();
    let window = blocking(move || load_chunks(&app2, &query)).await?;
    Ok(Json(window))
}

async fn lines(
    State(app): State<App>,
    Query(query): Query<LineQuery>,
) -> Result<Json<Value>, ApiError> {
    let app2 = app.clone();
    let payload = blocking(move || load_lines(&app2, &query)).await?;
    Ok(Json(payload))
}

async fn log_txt(State(app): State<App>, Path(id): Path<i64>) -> Result<Response, ApiError> {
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

async fn ws(State(app): State<App>, upgrade: WebSocketUpgrade) -> impl IntoResponse {
    upgrade
        .max_message_size(16 * 1024 * 1024)
        .max_frame_size(16 * 1024 * 1024)
        .on_upgrade(move |socket| handle_socket(socket, app))
}

async fn handle_socket(mut socket: WebSocket, app: App) {
    let mut live: Option<broadcast::Receiver<LiveEvent>> = None;
    let mut sub: Option<Sub> = None;
    loop {
        tokio::select! {
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(Message::Text(text))) => {
                        if handle_text(&app, &mut socket, &mut live, &mut sub, &text).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Binary(data))) => {
                        if let Err(message) = app.write(&data, "web") {
                            if socket.send(Message::Text(error_text(&message))).await.is_err() {
                                break;
                            }
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        if socket.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Err(_)) => break,
                    Some(Ok(Message::Pong(_))) => {}
                }
            }
            ev = wait_live(&mut live) => {
                match ev {
                    Ok(event) => {
                        if forward(&mut socket, &mut sub, event).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        let Some(current) = sub.as_ref() else { continue; };
                        let requested = current.requested.clone();
                        if send_backlog(
                            &app,
                            &mut socket,
                            &mut live,
                            &mut sub,
                            requested,
                        ).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }
}

struct Sub {
    requested: Requested,
    session_id: Option<i64>,
    last_chunk_id: i64,
    last_line_id: i64,
}

#[derive(Clone)]
struct Requested {
    target: BacklogTarget,
    max_bytes: usize,
    request_id: Option<u64>,
}

async fn wait_live(
    live: &mut Option<broadcast::Receiver<LiveEvent>>,
) -> Result<LiveEvent, broadcast::error::RecvError> {
    match live.as_mut() {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

async fn handle_text(
    app: &App,
    socket: &mut WebSocket,
    live: &mut Option<broadcast::Receiver<LiveEvent>>,
    sub: &mut Option<Sub>,
    text: &str,
) -> Result<(), ()> {
    let msg: ClientMsg = match serde_json::from_str(text) {
        Ok(msg) => msg,
        Err(_) => {
            socket
                .send(Message::Text(error_text("无法解析消息")))
                .await
                .map_err(|_| ())?;
            return Ok(());
        }
    };
    let max_bytes = msg.max_bytes.unwrap_or(crate::db::DEFAULT_TAIL_BYTES);
    let request = |target| Requested {
        target,
        max_bytes,
        request_id: msg.request_id,
    };
    match msg.t.as_str() {
        "ping" => {
            socket
                .send(Message::Text(r#"{"t":"pong"}"#.into()))
                .await
                .map_err(|_| ())?;
        }
        "subscribe_latest" => {
            send_backlog(app, socket, live, sub, request(BacklogTarget::Latest)).await?;
        }
        "subscribe_device" => {
            let Some(device) = msg.device.clone() else {
                socket
                    .send(Message::Text(error_text("缺少 device")))
                    .await
                    .map_err(|_| ())?;
                return Ok(());
            };
            send_backlog(
                app,
                socket,
                live,
                sub,
                request(BacklogTarget::Device(normalize_device(&device))),
            )
            .await?;
        }
        "subscribe" => {
            let Some(session_id) = msg.session_id else {
                socket
                    .send(Message::Text(error_text("缺少 session_id")))
                    .await
                    .map_err(|_| ())?;
                return Ok(());
            };
            send_backlog(
                app,
                socket,
                live,
                sub,
                request(BacklogTarget::Session(session_id)),
            )
            .await?;
        }
        "write_text" => {
            let data = msg.text.unwrap_or_default().into_bytes();
            if let Err(message) = app.write_if_current(&data, "web", msg.session_id) {
                socket
                    .send(Message::Text(error_text(&message)))
                    .await
                    .map_err(|_| ())?;
            }
        }
        "write_b64" => match decode_b64(msg.b64.as_deref().unwrap_or("")) {
            Ok(data) => {
                if let Err(message) = app.write_if_current(&data, "web", msg.session_id) {
                    socket
                        .send(Message::Text(error_text(&message)))
                        .await
                        .map_err(|_| ())?;
                }
            }
            Err(message) => {
                socket
                    .send(Message::Text(error_text(&message)))
                    .await
                    .map_err(|_| ())?;
            }
        },
        other => {
            socket
                .send(Message::Text(error_text(&format!("未知消息: {other}"))))
                .await
                .map_err(|_| ())?;
        }
    }
    Ok(())
}

async fn send_backlog(
    app: &App,
    socket: &mut WebSocket,
    live: &mut Option<broadcast::Receiver<LiveEvent>>,
    sub: &mut Option<Sub>,
    requested: Requested,
) -> Result<(), ()> {
    let rx = app.subscribe();
    let app2 = app.clone();
    let target = requested.target.clone();
    let max_bytes = requested.max_bytes;
    let loaded =
        match tokio::task::spawn_blocking(move || app2.load_backlog(target, max_bytes)).await {
            Ok(Ok(backlog)) => backlog,
            Ok(Err(err)) => {
                socket
                    .send(Message::Text(error_text(&err.to_string())))
                    .await
                    .map_err(|_| ())?;
                return Ok(());
            }
            Err(_) => return Err(()),
        };
    let mut payload = backlog_json(&loaded);
    payload["request_id"] = json!(requested.request_id);
    let payload = serde_json::to_string(&payload).map_err(|_| ())?;
    socket.send(Message::Text(payload)).await.map_err(|_| ())?;
    *sub = Some(Sub {
        requested,
        session_id: loaded
            .session
            .as_ref()
            .map(|s| s.id)
            .filter(|id| Some(*id) == loaded.active_session_id),
        last_chunk_id: loaded.chunks.last().map_or(0, |c| c.id),
        last_line_id: loaded.lines.last().map_or(0, |l| l.id),
    });
    *live = Some(rx);
    Ok(())
}

async fn forward(
    socket: &mut WebSocket,
    sub: &mut Option<Sub>,
    event: LiveEvent,
) -> Result<(), ()> {
    match event {
        LiveEvent::Session(note) => {
            socket
                .send(Message::Text(session_event_json(&note)))
                .await
                .map_err(|_| ())?;
        }
        LiveEvent::Chunk(chunk) => {
            let Some(current) = sub.as_mut() else {
                return Ok(());
            };
            if Some(chunk.session_id) != current.session_id || chunk.id <= current.last_chunk_id {
                return Ok(());
            }
            current.last_chunk_id = chunk.id;
            socket
                .send(Message::Text(chunk_event_json(&chunk)))
                .await
                .map_err(|_| ())?;
        }
        LiveEvent::Lines(lines) => {
            let Some(current) = sub.as_mut() else {
                return Ok(());
            };
            if Some(lines.session_id) != current.session_id {
                return Ok(());
            }
            let fresh: Vec<&LineRow> = lines
                .lines
                .iter()
                .filter(|line| line.id > current.last_line_id)
                .collect();
            if fresh.is_empty() {
                return Ok(());
            }
            if let Some(last) = fresh.last() {
                current.last_line_id = last.id;
            }
            socket
                .send(Message::Text(lines_event_json(lines.session_id, &fresh)))
                .await
                .map_err(|_| ())?;
        }
        LiveEvent::Ports => {
            socket
                .send(Message::Text(r#"{"t":"ports"}"#.into()))
                .await
                .map_err(|_| ())?;
        }
    }
    Ok(())
}

fn load_chunks(app: &App, query: &ChunkQuery) -> Result<Value, ApiError> {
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

fn load_lines(app: &App, query: &LineQuery) -> Result<Value, ApiError> {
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

fn line_page_json(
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

async fn llm_help() -> Json<Value> {
    Json(json!({
        "ok": true,
        "summary": format!("控制本机串口。调试口默认 {LLM_DEFAULT_DEVICE}，115200 8N1，DTR/RTS 拉低。发送命令默认在末尾补 CR。"),
        "commands": [
            {"method": "GET", "path": "/api/llm/status", "use": "串口是否打开、当前会话、收发字节"},
            {"method": "GET", "path": "/api/llm/ports", "use": "现在能看到的串口"},
            {"method": "POST", "path": "/api/llm/start", "body": {"device": LLM_DEFAULT_DEVICE, "baud": 115200}, "use": format!("打开串口并开始记录。不填 device 时用 {LLM_DEFAULT_DEVICE}")},
            {"method": "POST", "path": "/api/llm/stop", "use": "关闭串口，停止记录"},
            {"method": "POST", "path": "/api/llm/send", "body": {"command": "ll", "wait_ms": 800, "n": 40}, "use": "发送一条命令。默认补 CR，等一小段时间后把新出现的行一起返回"},
            {"method": "GET", "path": "/api/llm/lines?n=50", "use": "这块串口最新的 n 行文本"},
            {"method": "GET", "path": "/api/llm/history?n=50&before_id=123", "use": "按写入顺序往前翻。before_id 用上一页最小的 id，省略则从最新开始"}
        ]
    }))
}

async fn llm_status(State(app): State<App>) -> Result<Json<Value>, ApiError> {
    let app2 = app.clone();
    let value = blocking(move || llm_status_value(&app2)).await?;
    Ok(Json(value))
}

async fn llm_start(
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
    let app2 = app.clone();
    let device_for_check = cfg.device.clone();
    let already = blocking(move || {
        let status = app2
            .status()
            .map_err(|err| ApiError::internal(err.to_string()))?;
        let same = status.active
            && status.session.as_ref().is_some_and(|row| {
                same_device(&row.device, &device_for_check) && row.baud == baud as i64
            });
        Ok(same)
    })
    .await?;
    if already {
        return llm_status(State(app)).await;
    }
    let app2 = app.clone();
    blocking(move || app2.open(cfg).map(|_| ()).map_err(ApiError::bad)).await?;
    llm_status(State(app)).await
}

async fn llm_stop(State(app): State<App>) -> Result<Json<Value>, ApiError> {
    let app2 = app.clone();
    blocking(move || app2.close().map_err(ApiError::bad)).await?;
    llm_status(State(app)).await
}

async fn llm_send(
    State(app): State<App>,
    Json(body): Json<LlmSend>,
) -> Result<Json<Value>, ApiError> {
    let data = llm_command_bytes(&body)?;
    let wait_ms = body.wait_ms.unwrap_or(800).min(5_000);
    let n = body.n.unwrap_or(40).clamp(1, 200);
    let app2 = app.clone();
    let before = blocking(move || llm_newest_line_id(&app2)).await?;
    let written = app.write(&data, "llm").map_err(|message| {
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
    let value = blocking(move || llm_lines_after(&app2, before, n, written)).await?;
    Ok(Json(value))
}

async fn llm_lines(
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

async fn llm_history(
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

fn llm_line_count(n: Option<usize>, limit: Option<usize>) -> usize {
    n.or(limit).unwrap_or(50).clamp(1, 500)
}

fn llm_status_value(app: &App) -> Result<Value, ApiError> {
    let target = llm_target(app, None, None)?;
    let status = app
        .status()
        .map_err(|err| ApiError::internal(err.to_string()))?;
    Ok(json!({
        "ok": true,
        "active": status.active,
        "error": status.error,
        "device": target.session.as_ref().map(|row| row.device.clone()).unwrap_or(target.device),
        "session_id": target.session.as_ref().map(|row| row.id),
        "baud": target.session.as_ref().map(|row| row.baud),
        "frame": target.session.as_ref().map(|row| row.frame()),
        "rx_bytes": status.rx_bytes,
        "tx_bytes": status.tx_bytes,
        "last_rx_wall_ns": status.last_rx_wall_ns.map(|value| value.to_string()),
    }))
}

fn llm_newest_line_id(app: &App) -> Result<i64, ApiError> {
    let status = app
        .status()
        .map_err(|err| ApiError::internal(err.to_string()))?;
    let Some(session) = status.session else {
        return Ok(0);
    };
    let rows = app
        .db()
        .lines_tail(session.id, 1)
        .map_err(|err| ApiError::internal(err.to_string()))?;
    Ok(rows.last().map(|line| line.id).unwrap_or(0))
}

fn llm_lines_after(app: &App, before: i64, n: usize, written: usize) -> Result<Value, ApiError> {
    let target = llm_target(app, None, None)?;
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

struct LlmFocus {
    device: String,
    session: Option<SessionRow>,
    active: bool,
}

fn llm_target(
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
            .session
            .as_ref()
            .is_some_and(|row| row.id == session.id);
        let device = session.device.clone();
        return Ok(LlmFocus {
            device,
            session: Some(session),
            active,
        });
    }
    if let Some(device) = device.filter(|value| !value.trim().is_empty()) {
        let device = normalize_device(&device);
        let active = status
            .session
            .as_ref()
            .is_some_and(|row| same_device(&row.device, &device));
        let session = if active {
            status.session.clone()
        } else {
            db.latest_session_for_device(&device)
                .map_err(|err| ApiError::internal(err.to_string()))?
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

fn llm_line_page(target: &LlmFocus, rows: Vec<LineRow>, has_more: bool) -> Value {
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

fn llm_line(row: &LineRow) -> Value {
    json!({
        "id": row.id,
        "session_id": row.session_id,
        "dir": row.dir.as_str(),
        "time": format_local_ns(row.end_wall_ns),
        "text": row.text,
    })
}

fn llm_command_bytes(body: &LlmSend) -> Result<Vec<u8>, ApiError> {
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

fn render_log(app: &App, id: i64) -> Result<String, ApiError> {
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

fn one_line(text: &str) -> String {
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

fn session_json(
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

fn chunk_json(row: &ChunkRow) -> Value {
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

fn line_json(row: &LineRow) -> Value {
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

fn backlog_json(backlog: &Backlog) -> Value {
    let session = backlog.session.as_ref().map(|row| {
        session_json(
            row,
            backlog.active_session_id == Some(row.id),
            backlog.rx_bytes,
            backlog.tx_bytes,
            backlog.last_rx_wall_ns,
        )
    });
    json!({
        "t": "backlog",
        "reset": true,
        "active_session_id": backlog.active_session_id,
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

fn chunk_event_json(chunk: &ChunkMsg) -> String {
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

fn lines_event_json(session_id: i64, lines: &[&LineRow]) -> String {
    json!({
        "t": "lines",
        "session_id": session_id,
        "lines": lines.iter().copied().map(line_json).collect::<Vec<_>>(),
    })
    .to_string()
}

fn session_event_json(note: &SessionNote) -> String {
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

fn error_text(message: &str) -> String {
    json!({"t": "error", "message": message}).to_string()
}

fn parse_ns(value: &str) -> Result<i64, ApiError> {
    value
        .parse()
        .map_err(|_| ApiError::bad(format!("时间戳无效: {value}")))
}

fn decode_b64(value: &str) -> Result<Vec<u8>, String> {
    base64::engine::general_purpose::STANDARD
        .decode(value.trim())
        .map_err(|_| "base64 无效".to_string())
}

#[derive(Deserialize)]
struct LlmStart {
    device: Option<String>,
    #[serde(default = "default_baud")]
    baud: u32,
    #[serde(default = "default_bits")]
    data_bits: u8,
    #[serde(default = "default_parity")]
    parity: String,
    #[serde(default = "default_stop")]
    stop_bits: String,
    #[serde(default = "default_flow")]
    flow: String,
    #[serde(default)]
    dtr: bool,
    #[serde(default)]
    rts: bool,
    #[serde(default = "default_true")]
    exclusive: bool,
}

#[derive(Deserialize)]
struct LlmSend {
    command: Option<String>,
    text: Option<String>,
    b64: Option<String>,
    #[serde(default = "default_cr")]
    eol: String,
    wait_ms: Option<u64>,
    n: Option<usize>,
}

#[derive(Deserialize)]
struct LlmReadQuery {
    n: Option<usize>,
    limit: Option<usize>,
    device: Option<String>,
    session_id: Option<i64>,
    before_id: Option<i64>,
}

fn default_cr() -> String {
    "cr".into()
}

#[derive(Deserialize)]
struct OpenBody {
    device: String,
    #[serde(default = "default_baud")]
    baud: u32,
    #[serde(default = "default_bits")]
    data_bits: u8,
    #[serde(default = "default_parity")]
    parity: String,
    #[serde(default = "default_stop")]
    stop_bits: String,
    #[serde(default = "default_flow")]
    flow: String,
    #[serde(default)]
    dtr: bool,
    #[serde(default)]
    rts: bool,
    #[serde(default = "default_true")]
    exclusive: bool,
}

impl OpenBody {
    fn into_config(self) -> Result<PortConfig, ApiError> {
        let cfg = PortConfig {
            device: self.device,
            baud: self.baud,
            data_bits: self.data_bits,
            parity: self.parity,
            stop_bits: self.stop_bits,
            flow: self.flow,
            dtr: self.dtr,
            rts: self.rts,
            exclusive: self.exclusive,
        };
        cfg.validate().map_err(ApiError::bad)?;
        Ok(cfg)
    }
}

#[derive(Deserialize)]
struct WriteBody {
    text: Option<String>,
    b64: Option<String>,
    source: Option<String>,
}

impl WriteBody {
    fn decode(&self) -> Result<Vec<u8>, ApiError> {
        match (&self.text, &self.b64) {
            (Some(_), Some(_)) => Err(ApiError::bad("text 和 b64 只能填一个")),
            (Some(text), None) => Ok(text.as_bytes().to_vec()),
            (None, Some(b64)) => decode_b64(b64).map_err(ApiError::bad),
            (None, None) => Err(ApiError::bad("需要 text 或 b64")),
        }
    }
}

#[derive(Deserialize)]
struct ClientMsg {
    t: String,
    request_id: Option<u64>,
    device: Option<String>,
    session_id: Option<i64>,
    max_bytes: Option<usize>,
    text: Option<String>,
    b64: Option<String>,
}

#[derive(Deserialize)]
struct LimitQuery {
    limit: Option<usize>,
}

#[derive(Deserialize)]
struct ChunkQuery {
    session_id: i64,
    before_id: Option<i64>,
    after_id: Option<i64>,
    from: Option<String>,
    max_bytes: Option<usize>,
    from_ns: Option<String>,
    to_ns: Option<String>,
}

#[derive(Deserialize)]
struct LineQuery {
    session_id: Option<i64>,
    device: Option<String>,
    before_id: Option<i64>,
    after_id: Option<i64>,
    skip: Option<usize>,
    from: Option<String>,
    exclude_session: Option<i64>,
    limit: Option<usize>,
    total: Option<bool>,
    from_ns: Option<String>,
    to_ns: Option<String>,
}

fn default_baud() -> u32 {
    115200
}
fn default_bits() -> u8 {
    8
}
fn default_parity() -> String {
    "none".into()
}
fn default_stop() -> String {
    "1".into()
}
fn default_flow() -> String {
    "none".into()
}
fn default_true() -> bool {
    true
}

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    message: String,
}

impl ApiError {
    fn bad(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
        }
    }
    fn conflict(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            message: message.into(),
        }
    }
    fn internal(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: message.into(),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(json!({"ok": false, "error": self.message})),
        )
            .into_response()
    }
}

async fn blocking<T: Send + 'static>(
    job: impl FnOnce() -> Result<T, ApiError> + Send + 'static,
) -> Result<T, ApiError> {
    match tokio::task::spawn_blocking(job).await {
        Ok(result) => result,
        Err(err) => Err(ApiError::internal(err.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::temp_db;
    use crate::linebuf::{Dir, LineAssembler};
    use crate::timeutil::Stamp;
    use axum::body::to_bytes;
    use axum::http::Request;
    use futures_util::{SinkExt, StreamExt};
    use std::sync::Arc;
    use tower::ServiceExt;

    #[cfg(windows)]
    #[test]
    fn port_list_marks_com_alias_and_uses_its_latest_settings() {
        let tmp = temp_db();
        for (i, (device, baud)) in [
            ("com10", 9600),
            (r"\\.\COm10", 115200),
            ("/dev/COM10", 57600),
        ]
        .into_iter()
        .enumerate()
        {
            let body: OpenBody =
                serde_json::from_value(json!({"device": device, "baud": baud})).unwrap();
            tmp.db
                .save_last_port(
                    &body.into_config().unwrap(),
                    Stamp {
                        wall_ns: i as i64,
                        mono_ns: i as i64,
                    },
                )
                .unwrap();
        }
        let listed = vec![PortInfo {
            name: "COM10".into(),
            path: "COM10".into(),
            label: "COM10".into(),
        }];
        let saved = tmp.db.list_saved_ports().unwrap();
        let body = port_list(listed, Some(r"\\.\com10"), &saved);
        assert_eq!(body["ports"].as_array().unwrap().len(), 1);
        let item = &body["ports"][0];
        assert_eq!(item["path"], "COM10");
        assert_eq!(item["label"], "COM10  · 使用中");
        assert_eq!(item["baud"], 115200);
    }

    #[tokio::test]
    async fn page_and_history_roundtrip() {
        let tmp = temp_db();
        let session = tmp
            .db
            .insert_session(
                &PortConfig {
                    device: "/dev/ttyUSB0".into(),
                    baud: 115200,
                    data_bits: 8,
                    parity: "none".into(),
                    stop_bits: "1".into(),
                    flow: "none".into(),
                    dtr: false,
                    rts: false,
                    exclusive: true,
                },
                Stamp {
                    wall_ns: 1_700_000_000_000_000_000,
                    mono_ns: 10,
                },
            )
            .unwrap();
        let mut asm = LineAssembler::new(Dir::Rx);
        tmp.db
            .commit_chunk(
                session.id,
                Dir::Rx,
                Stamp {
                    wall_ns: 1_700_000_000_123_456_789,
                    mono_ns: 20,
                },
                b"hi\n",
                None,
                &mut asm,
            )
            .unwrap();
        let app = App::new(Arc::clone(&tmp.db));
        let response = router(app.clone())
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let html = to_bytes(response.into_body(), 2_000_000).await.unwrap();
        let html = String::from_utf8(html.to_vec()).unwrap();
        assert!(html.contains("终端"));
        assert!(html.contains("/vendor/xterm.min.js"));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            axum::serve(listener, router(app))
                .with_graceful_shutdown(async move {
                    let _ = stop_rx.await;
                })
                .await
                .unwrap();
        });

        let (mut socket, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws"))
            .await
            .unwrap();
        socket
            .send(tokio_tungstenite::tungstenite::Message::Text(
                r#"{"t":"subscribe_latest"}"#.into(),
            ))
            .await
            .unwrap();
        let message = socket.next().await.unwrap().unwrap();
        let text = message.into_text().unwrap();
        let payload: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(payload["t"], "backlog");
        assert_eq!(payload["session"]["id"], session.id);
        assert_eq!(payload["session"]["rx_bytes"], 3);
        assert_eq!(payload["show_marker"], false);
        assert_eq!(payload["history_lines"][0]["text"], "hi");
        assert_eq!(
            payload["history_lines"][0]["start_wall_ns"],
            "1700000000123456789"
        );

        socket.close(None).await.unwrap();
        let _ = stop_tx.send(());
        server.await.unwrap();
    }

    async fn llm_body(app: App, request: Request<Body>) -> (StatusCode, Value) {
        let response = router(app).oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 1_000_000).await.unwrap();
        let value = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| panic!("无法解析 {status} {}", String::from_utf8_lossy(&bytes)));
        (status, value)
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn lagged_subscription_keeps_target_window_and_live_stream() {
        use serialport::SerialPort;
        use std::io::Write;
        use tokio_tungstenite::tungstenite::Message as WsMsg;
        let tmp = temp_db();
        let app = App::new(Arc::clone(&tmp.db));
        let (mut master, slave) = serialport::TTYPort::pair().unwrap();
        let device = slave.name().unwrap();
        drop(slave);
        let cfg: OpenBody =
            serde_json::from_value(json!({"device":device,"exclusive":false})).unwrap();
        let session = app.open(cfg.into_config().unwrap()).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let service = router(app.clone());
        let server = tokio::spawn(async move { axum::serve(listener, service).await.unwrap() });
        for (request, marker) in [
            ("subscribe_latest", true),
            ("subscribe_device", true),
            ("subscribe", false),
        ] {
            let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws"))
                .await
                .unwrap();
            ws.send(WsMsg::Text(
                json!({"t":request,"device":device,"session_id":session.id,
                "request_id":17,"max_bytes":1})
                .to_string(),
            ))
            .await
            .unwrap();
            for round in 0..2 {
                let raw = tokio::time::timeout(std::time::Duration::from_secs(3), ws.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                let msg: Value = serde_json::from_str(raw.to_text().unwrap()).unwrap();
                assert_eq!(msg["t"], "backlog");
                assert_eq!(msg["show_marker"], marker);
                assert_eq!(msg["request_id"], 17);
                assert!(msg["chunks"].as_array().unwrap().len() <= 1);
                if round == 0 {
                    // This current-thread runtime cannot drain the receiver until we yield.
                    for _ in 0..5000 {
                        app.note_ports_changed();
                    }
                }
            }
            writeln!(master, "{request}").unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(3), async {
                loop {
                    let raw = ws.next().await.unwrap().unwrap();
                    let msg: Value = serde_json::from_str(raw.to_text().unwrap()).unwrap();
                    if msg["t"] == "lines" {
                        assert_eq!(msg["session_id"], session.id);
                        assert_eq!(msg["lines"][0]["text"], request);
                        break;
                    }
                }
            })
            .await
            .unwrap();
            ws.close(None).await.unwrap();
        }
        app.close().unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn llm_reads_history_without_a_serial_port() {
        let tmp = temp_db();
        let session = tmp
            .db
            .insert_session(
                &PortConfig {
                    device: "/dev/ttyUSB0".into(),
                    baud: 115200,
                    data_bits: 8,
                    parity: "none".into(),
                    stop_bits: "1".into(),
                    flow: "none".into(),
                    dtr: false,
                    rts: false,
                    exclusive: true,
                },
                Stamp {
                    wall_ns: 1_700_000_000_000_000_000,
                    mono_ns: 10,
                },
            )
            .unwrap();
        let mut asm = LineAssembler::new(Dir::Rx);
        for (i, text) in ["one\n", "two\n", "three\n"].into_iter().enumerate() {
            tmp.db
                .commit_chunk(
                    session.id,
                    Dir::Rx,
                    Stamp {
                        wall_ns: 1_700_000_000_000_000_000 + i as i64,
                        mono_ns: 20 + i as i64,
                    },
                    text.as_bytes(),
                    None,
                    &mut asm,
                )
                .unwrap();
        }
        let app = App::new(Arc::clone(&tmp.db));
        let (status, help) = llm_body(
            app.clone(),
            Request::builder()
                .uri("/api/llm")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let listed = help["commands"].to_string();
        assert!(listed.contains("/api/llm/send"));
        assert!(listed.contains("/api/llm/history"));

        let (status, latest) = llm_body(
            app.clone(),
            Request::builder()
                .uri("/api/llm/lines?n=2")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(latest["lines"].as_array().unwrap().len(), 2);
        assert_eq!(latest["lines"][0]["text"], "two");
        assert_eq!(latest["lines"][1]["text"], "three");
        assert_eq!(latest["has_more"], true);
        let before = latest["next_before"].as_i64().unwrap();

        let (status, older) = llm_body(
            app.clone(),
            Request::builder()
                .uri(format!("/api/llm/history?n=10&before_id={before}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(older["lines"].as_array().unwrap().len(), 1);
        assert_eq!(older["lines"][0]["text"], "one");
        assert_eq!(older["has_more"], false);
    }

    #[tokio::test]
    async fn lines_and_chunks_seek_from_either_end() {
        let tmp = temp_db();
        let session = tmp
            .db
            .insert_session(
                &PortConfig {
                    device: "/dev/ttyUSB0".into(),
                    baud: 115200,
                    data_bits: 8,
                    parity: "none".into(),
                    stop_bits: "1".into(),
                    flow: "none".into(),
                    dtr: false,
                    rts: false,
                    exclusive: true,
                },
                Stamp {
                    wall_ns: 1_700_000_000_000_000_000,
                    mono_ns: 10,
                },
            )
            .unwrap();
        let mut asm = LineAssembler::new(Dir::Rx);
        for i in 0..5 {
            tmp.db
                .commit_chunk(
                    session.id,
                    Dir::Rx,
                    Stamp {
                        wall_ns: 1_700_000_000_000_000_000 + i,
                        mono_ns: 20 + i,
                    },
                    format!("row{i}\n").as_bytes(),
                    None,
                    &mut asm,
                )
                .unwrap();
        }
        let app = App::new(Arc::clone(&tmp.db));
        let (status, oldest) = llm_body(
            app.clone(),
            Request::builder()
                .uri(format!(
                    "/api/lines?session_id={}&from=oldest&limit=2&total=true",
                    session.id
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{oldest}");
        assert_eq!(oldest["lines"][0]["text"], "row0");
        assert_eq!(oldest["lines"][1]["text"], "row1");
        assert_eq!(oldest["has_older"], false);
        assert_eq!(oldest["has_newer"], true);
        assert_eq!(oldest["total"], 5);
        assert_eq!(oldest["older"], 0);
        let after = oldest["lines"][1]["id"].as_i64().unwrap();
        let (status, newer) = llm_body(
            app.clone(),
            Request::builder()
                .uri(format!(
                    "/api/lines?device=/dev/ttyUSB0&after_id={after}&limit=2&total=true"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{newer}");
        assert_eq!(newer["lines"][0]["text"], "row2");
        assert_eq!(newer["older"], 2);
        let (status, skipped) = llm_body(
            app.clone(),
            Request::builder()
                .uri("/api/lines?device=/dev/ttyUSB0&skip=3&limit=2&total=true")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{skipped}");
        assert_eq!(skipped["lines"][0]["text"], "row3");
        assert_eq!(skipped["has_newer"], false);
        assert_eq!(skipped["has_older"], true);
        let (status, head) = llm_body(
            app,
            Request::builder()
                .uri(format!(
                    "/api/chunks?session_id={}&from=oldest&max_bytes=8",
                    session.id
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{head}");
        assert_eq!(head["truncated"], false);
        assert_eq!(head["has_newer"], true);
        assert!(!head["chunks"].as_array().unwrap().is_empty());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn llm_drives_a_pty() {
        use serialport::SerialPort;
        use std::io::Read;

        let tmp = temp_db();
        let app = App::new(Arc::clone(&tmp.db));
        let (mut master, slave) = serialport::TTYPort::pair().expect("pty");
        let path = slave.name().expect("slave path");
        drop(slave);
        let (status, started) = llm_body(
            app.clone(),
            Request::builder()
                .method("POST")
                .uri("/api/llm/start")
                .header("content-type", "application/json")
                .body(Body::from(format!(
                    r#"{{"device":"{path}","exclusive":false}}"#
                )))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{started}");
        assert_eq!(started["active"], true);

        let (status, sent) = llm_body(
            app.clone(),
            Request::builder()
                .method("POST")
                .uri("/api/llm/send")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"command":"hi","wait_ms":400}"#))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{sent}");
        assert_eq!(sent["bytes"], 3);
        assert!(
            sent["text"].as_str().unwrap_or("").contains("tx hi"),
            "{sent}"
        );
        let mut echoed = [0u8; 8];
        master
            .set_timeout(std::time::Duration::from_millis(500))
            .unwrap();
        let got = master.read(&mut echoed).unwrap_or(0);
        assert_eq!(&echoed[..got], b"hi\r");

        let (status, stopped) = llm_body(
            app.clone(),
            Request::builder()
                .method("POST")
                .uri("/api/llm/stop")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{stopped}");
        assert_eq!(stopped["active"], false);
    }

    #[tokio::test]
    async fn closing_a_stale_selection_conflicts_but_unconditional_close_is_idempotent() {
        let tmp = temp_db();
        let app = App::new(Arc::clone(&tmp.db));
        for (uri, expected) in [
            ("/api/session?session_id=42", StatusCode::CONFLICT),
            ("/api/session", StatusCode::OK),
        ] {
            let (status, _) = llm_body(
                app.clone(),
                Request::builder()
                    .method("DELETE")
                    .uri(uri)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await;
            assert_eq!(status, expected);
        }
    }

    #[tokio::test]
    async fn llm_reports_platform_default_and_rejects_closed_writes() {
        let tmp = temp_db();
        let app = App::new(Arc::clone(&tmp.db));
        let default = if cfg!(windows) {
            "COM1"
        } else {
            "/dev/ttyUSB0"
        };
        let Json(help) = llm_help().await;
        let start = help["commands"]
            .as_array()
            .unwrap()
            .iter()
            .find(|cmd| cmd["path"] == "/api/llm/start")
            .unwrap();
        assert_eq!(start["body"]["device"], default);
        assert_eq!(llm_status_value(&app).unwrap()["device"], default);
        let response = router(app)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/llm/send")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"command":"ll"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
    }
}

//! WebSocket 订阅、补历史和实时转发。

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::response::IntoResponse;
use serde_json::json;
use tokio::sync::broadcast;

use super::json::{
    backlog_json, chunk_event_json, error_text, lines_event_json, session_event_json,
};
use super::types::{decode_b64, ClientMsg};
use crate::app::{App, BacklogTarget};
use crate::bus::LiveEvent;
use crate::db::LineRow;
use crate::ports::normalize_device;

pub(in crate::http) async fn ws(
    State(app): State<App>,
    upgrade: WebSocketUpgrade,
) -> impl IntoResponse {
    upgrade
        .max_message_size(16 * 1024 * 1024)
        .max_frame_size(16 * 1024 * 1024)
        .on_upgrade(move |socket| handle_socket(socket, app))
}

pub(in crate::http) async fn handle_socket(mut socket: WebSocket, app: App) {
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
                        let target_session = sub.as_ref().and_then(|current| current.session_id);
                        if let Err(message) = app.write_if_current(&data, "web", target_session) {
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

pub(in crate::http) struct Sub {
    requested: Requested,
    session_id: Option<i64>,
    last_chunk_id: i64,
    last_line_id: i64,
}

#[derive(Clone)]
pub(in crate::http) struct Requested {
    target: BacklogTarget,
    max_bytes: usize,
    request_id: Option<u64>,
}

pub(in crate::http) async fn wait_live(
    live: &mut Option<broadcast::Receiver<LiveEvent>>,
) -> Result<LiveEvent, broadcast::error::RecvError> {
    match live.as_mut() {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

pub(in crate::http) async fn handle_text(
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
            if let Err(message) =
                app.write_target(&data, "web", msg.session_id, msg.device.as_deref())
            {
                socket
                    .send(Message::Text(error_text(&message)))
                    .await
                    .map_err(|_| ())?;
            }
        }
        "write_b64" => match decode_b64(msg.b64.as_deref().unwrap_or("")) {
            Ok(data) => {
                if let Err(message) =
                    app.write_target(&data, "web", msg.session_id, msg.device.as_deref())
                {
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

pub(in crate::http) async fn send_backlog(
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

pub(in crate::http) async fn forward(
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

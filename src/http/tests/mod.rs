#[cfg(windows)]
use super::api::port_list;
use super::router;
use super::types::OpenBody;
use crate::app::App;
use crate::config::PortConfig;
use crate::db::temp_db;
use crate::linebuf::{Dir, LineAssembler};
#[cfg(windows)]
use crate::ports::PortInfo;
use crate::timeutil::Stamp;
use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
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
    let body = port_list(listed, &[r"\\.\com10".into()], &saved);
    assert_eq!(body["ports"].as_array().unwrap().len(), 1);
    let item = &body["ports"][0];
    assert_eq!(item["path"], "COM10");
    assert_eq!(item["label"], "COM10  · 使用中");
    assert_eq!(item["active"], true);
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

pub(super) async fn llm_body(app: App, request: Request<Body>) -> (StatusCode, Value) {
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
    let cfg: OpenBody = serde_json::from_value(json!({"device":device,"exclusive":false})).unwrap();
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

#[cfg(unix)]
#[tokio::test]
async fn multi_port_http_and_websocket_streams_stay_isolated() {
    use serialport::SerialPort;
    use std::io::Write;
    use tokio_tungstenite::tungstenite::Message as WsMsg;

    let tmp = temp_db();
    let app = App::new(Arc::clone(&tmp.db));
    let (mut master_a, slave_a) = serialport::TTYPort::pair().unwrap();
    let dev_a = slave_a.name().unwrap();
    drop(slave_a);
    let (mut master_b, slave_b) = serialport::TTYPort::pair().unwrap();
    let dev_b = slave_b.name().unwrap();
    drop(slave_b);

    let (st_a, opened_a) = llm_body(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/session")
            .header("content-type", "application/json")
            .body(Body::from(
                json!({"device": dev_a, "exclusive": false}).to_string(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(st_a, StatusCode::OK, "{opened_a}");
    let id_a = opened_a["session"]["id"].as_i64().unwrap();

    let (st_b, opened_b) = llm_body(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/session")
            .header("content-type", "application/json")
            .body(Body::from(
                json!({"device": dev_b, "exclusive": false}).to_string(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(st_b, StatusCode::OK, "{opened_b}");
    let id_b = opened_b["session"]["id"].as_i64().unwrap();

    let (st, state_body) = llm_body(
        app.clone(),
        Request::builder()
            .uri("/api/session")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(state_body["active"], true);
    assert_eq!(state_body["sessions"].as_array().unwrap().len(), 2);

    let (st, ports_body) = llm_body(
        app.clone(),
        Request::builder()
            .uri("/api/ports")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let active_ports: Vec<&Value> = ports_body["ports"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|p| p["active"] == true)
        .collect();
    assert_eq!(active_ports.len(), 2);

    // 两个 WebSocket 分别订阅 dev_a 和 dev_b，各自只收到自己串口的实时行。
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let service = router(app.clone());
    let server = tokio::spawn(async move { axum::serve(listener, service).await.unwrap() });

    let (mut ws_a, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws"))
        .await
        .unwrap();
    let (mut ws_b, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws"))
        .await
        .unwrap();

    ws_a.send(WsMsg::Text(
        json!({"t": "subscribe_device", "device": dev_a, "request_id": 1}).to_string(),
    ))
    .await
    .unwrap();
    ws_b.send(WsMsg::Text(
        json!({"t": "subscribe_device", "device": dev_b, "request_id": 2}).to_string(),
    ))
    .await
    .unwrap();

    let back_a: Value =
        serde_json::from_str(ws_a.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    let back_b: Value =
        serde_json::from_str(ws_b.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(back_a["active_session_id"], id_a);
    assert_eq!(back_b["active_session_id"], id_b);

    writeln!(master_a, "only-for-a").unwrap();
    writeln!(master_b, "only-for-b").unwrap();

    async fn wait_text<S>(ws: &mut S, expected_sid: i64, expected_text: &str)
    where
        S: StreamExt<Item = Result<WsMsg, tokio_tungstenite::tungstenite::Error>> + Unpin,
    {
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                let raw = ws.next().await.unwrap().unwrap();
                let msg: Value = serde_json::from_str(raw.to_text().unwrap()).unwrap();
                if msg["t"] == "lines" {
                    assert_eq!(msg["session_id"], expected_sid);
                    if msg["lines"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|line| line["text"] == expected_text)
                    {
                        break;
                    }
                }
            }
        })
        .await
        .unwrap();
    }
    wait_text(&mut ws_a, id_a, "only-for-a").await;
    wait_text(&mut ws_b, id_b, "only-for-b").await;

    // 仅关闭 A，B 保持活跃。
    let (st, _) = llm_body(
        app.clone(),
        Request::builder()
            .method("DELETE")
            .uri(format!("/api/session?session_id={id_a}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, after_close) = llm_body(
        app.clone(),
        Request::builder()
            .uri("/api/session")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(after_close["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(after_close["sessions"][0]["id"], id_b);

    ws_a.close(None).await.unwrap();
    ws_b.close(None).await.unwrap();
    app.close().unwrap();
    server.abort();
}

mod llm;
mod reg;

use super::super::llm::{llm_help, llm_status_value};
use super::super::router;
use super::llm_body;
use crate::app::App;
use crate::config::PortConfig;
use crate::db::temp_db;
use crate::linebuf::{Dir, LineAssembler};
use crate::timeutil::Stamp;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Json;
use std::sync::Arc;
use tower::ServiceExt;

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

#[cfg(unix)]
#[tokio::test]
async fn llm_drives_multiple_ptys_concurrently() {
    use serialport::SerialPort;
    use std::io::Read;

    let tmp = temp_db();
    let app = App::new(Arc::clone(&tmp.db));
    let (mut master_a, slave_a) = serialport::TTYPort::pair().expect("pty a");
    let path_a = slave_a.name().expect("slave a");
    drop(slave_a);
    let (mut master_b, slave_b) = serialport::TTYPort::pair().expect("pty b");
    let path_b = slave_b.name().expect("slave b");
    drop(slave_b);

    let (st, started_a) = llm_body(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/llm/start")
            .header("content-type", "application/json")
            .body(Body::from(format!(
                r#"{{"device":"{path_a}","exclusive":false}}"#
            )))
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{started_a}");
    assert_eq!(started_a["active"], true);
    assert_eq!(started_a["sessions"].as_array().unwrap().len(), 1);

    let (st, started_b) = llm_body(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/llm/start")
            .header("content-type", "application/json")
            .body(Body::from(format!(
                r#"{{"device":"{path_b}","exclusive":false}}"#
            )))
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{started_b}");
    assert_eq!(started_b["active"], true);
    assert_eq!(started_b["device"], path_b);
    assert_eq!(started_b["sessions"].as_array().unwrap().len(), 2);

    // 多路打开时不指定 device/session_id 发送应拒绝，避免发错串口。
    let (st, err) = llm_body(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/llm/send")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"command":"who","wait_ms":100}"#))
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{err}");

    // 指定 device 分别发送到 A 和 B。
    let (st, sent_a) = llm_body(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/llm/send")
            .header("content-type", "application/json")
            .body(Body::from(format!(
                r#"{{"device":"{path_a}","command":"cmd-a","wait_ms":300}}"#
            )))
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{sent_a}");
    assert!(sent_a["text"].as_str().unwrap().contains("tx cmd-a"));

    let (st, sent_b) = llm_body(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/llm/send")
            .header("content-type", "application/json")
            .body(Body::from(format!(
                r#"{{"device":"{path_b}","command":"cmd-b","wait_ms":300}}"#
            )))
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{sent_b}");
    assert!(sent_b["text"].as_str().unwrap().contains("tx cmd-b"));

    let mut buf = [0u8; 16];
    master_a
        .set_timeout(std::time::Duration::from_millis(500))
        .unwrap();
    let n_a = master_a.read(&mut buf).unwrap_or(0);
    assert_eq!(&buf[..n_a], b"cmd-a\r");

    master_b
        .set_timeout(std::time::Duration::from_millis(500))
        .unwrap();
    let n_b = master_b.read(&mut buf).unwrap_or(0);
    assert_eq!(&buf[..n_b], b"cmd-b\r");

    // 按 device 停止 A，B 保持采集。
    let (st, stopped_a) = llm_body(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/llm/stop")
            .header("content-type", "application/json")
            .body(Body::from(format!(r#"{{"device":"{path_a}"}}"#)))
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{stopped_a}");
    assert_eq!(stopped_a["active"], false);
    assert_eq!(stopped_a["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(stopped_a["sessions"][0]["device"], path_b);

    // 不带参数调用 stop 关闭剩余全部串口。
    let (st, stopped_all) = llm_body(
        app.clone(),
        Request::builder()
            .method("POST")
            .uri("/api/llm/stop")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{stopped_all}");
    assert_eq!(stopped_all["active"], false);
    assert!(stopped_all["sessions"].as_array().unwrap().is_empty());
}

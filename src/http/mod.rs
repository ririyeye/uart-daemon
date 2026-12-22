//! HTTP API、WebSocket 和静态文件。

mod api;
mod error;
mod json;
mod llm;
mod pages;
mod query;
mod types;
mod ws;

use axum::routing::get;
use axum::Router;

use api::{
    chunks, close_session, get_session, health, lines, log_txt, open_session, ports, sessions,
    write_bytes,
};
use llm::{llm_help, llm_history, llm_lines, llm_send, llm_start, llm_status, llm_stop};
use pages::{
    css, fit_js, history_js, index, js, pager_js, ports_js, prefs_js, socket_js, state_js, view_js,
    xterm_css, xterm_js,
};
use ws::ws;

use crate::app::App;

pub fn router(app: App) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/style.css", get(css))
        .route("/app.js", get(js))
        .route("/js/state.js", get(state_js))
        .route("/js/prefs.js", get(prefs_js))
        .route("/js/socket.js", get(socket_js))
        .route("/js/view.js", get(view_js))
        .route("/js/pager.js", get(pager_js))
        .route("/js/history.js", get(history_js))
        .route("/js/ports.js", get(ports_js))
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

#[cfg(test)]
mod tests;

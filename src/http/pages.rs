//! 网页和静态资源。

use axum::http::header;
use axum::response::IntoResponse;

pub(in crate::http) fn page(body: &'static str, content_type: &'static str) -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, content_type),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        body,
    )
}

pub(in crate::http) async fn index() -> impl IntoResponse {
    page(
        include_str!("../../web/index.html"),
        "text/html; charset=utf-8",
    )
}
pub(in crate::http) async fn css() -> impl IntoResponse {
    page(
        include_str!("../../web/style.css"),
        "text/css; charset=utf-8",
    )
}
pub(in crate::http) async fn js() -> impl IntoResponse {
    page(
        include_str!("../../web/app.js"),
        "text/javascript; charset=utf-8",
    )
}
pub(in crate::http) async fn state_js() -> impl IntoResponse {
    page(
        include_str!("../../web/js/state.js"),
        "text/javascript; charset=utf-8",
    )
}
pub(in crate::http) async fn prefs_js() -> impl IntoResponse {
    page(
        include_str!("../../web/js/prefs.js"),
        "text/javascript; charset=utf-8",
    )
}
pub(in crate::http) async fn socket_js() -> impl IntoResponse {
    page(
        include_str!("../../web/js/socket.js"),
        "text/javascript; charset=utf-8",
    )
}
pub(in crate::http) async fn view_js() -> impl IntoResponse {
    page(
        include_str!("../../web/js/view.js"),
        "text/javascript; charset=utf-8",
    )
}
pub(in crate::http) async fn pager_js() -> impl IntoResponse {
    page(
        include_str!("../../web/js/pager.js"),
        "text/javascript; charset=utf-8",
    )
}
pub(in crate::http) async fn history_js() -> impl IntoResponse {
    page(
        include_str!("../../web/js/history.js"),
        "text/javascript; charset=utf-8",
    )
}
pub(in crate::http) async fn ports_js() -> impl IntoResponse {
    page(
        include_str!("../../web/js/ports.js"),
        "text/javascript; charset=utf-8",
    )
}
pub(in crate::http) async fn xterm_css() -> impl IntoResponse {
    page(
        include_str!("../../web/vendor/xterm.css"),
        "text/css; charset=utf-8",
    )
}
pub(in crate::http) async fn xterm_js() -> impl IntoResponse {
    page(
        include_str!("../../web/vendor/xterm.min.js"),
        "text/javascript; charset=utf-8",
    )
}
pub(in crate::http) async fn fit_js() -> impl IntoResponse {
    page(
        include_str!("../../web/vendor/addon-fit.min.js"),
        "text/javascript; charset=utf-8",
    )
}

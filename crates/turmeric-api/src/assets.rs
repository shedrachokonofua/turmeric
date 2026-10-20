//! The UI build, embedded at compile time and served under `/app`. The build
//! directory is optional: without it the server still starts and `/app` says
//! how to build the UI.

use axum::{
    Router,
    extract::Path,
    http::{StatusCode, header},
    response::{IntoResponse, Redirect, Response},
    routing::get,
};
use rust_embed::{Embed, EmbeddedFile};

#[derive(Embed)]
#[folder = "../../ui/build"]
#[allow_missing = true]
struct Ui;

const INDEX: &str = "index.html";
const PLACEHOLDER: &str = "<!doctype html>\n<meta charset=\"utf-8\">\n<title>Turmeric</title>\n<p>Turmeric UI not built: run bun run build in ui/</p>\n";

pub fn router<S: Clone + Send + Sync + 'static>() -> Router<S> {
    Router::new()
        .route("/app", get(|| async { Redirect::permanent("/app/") }))
        .route("/app/", get(index))
        .route("/app/{*path}", get(asset))
}

async fn index() -> Response {
    match Ui::get(INDEX) {
        Some(file) => serve(INDEX, file),
        None => placeholder(),
    }
}

/// A path with no embedded file is a client-side route when it has no file
/// extension, so it gets `index.html`. A missing file (`/app/x.js`) stays a 404
/// so a stale reference fails visibly instead of loading HTML as script.
async fn asset(Path(path): Path<String>) -> Response {
    if let Some(file) = Ui::get(&path) {
        return serve(&path, file);
    }
    let has_extension = path
        .rsplit('/')
        .next()
        .is_some_and(|name| name.contains('.'));
    match (has_extension, Ui::get(INDEX)) {
        (false, Some(file)) => serve(INDEX, file),
        (false, None) => placeholder(),
        (true, _) => StatusCode::NOT_FOUND.into_response(),
    }
}

fn serve(path: &str, file: EmbeddedFile) -> Response {
    ([(header::CONTENT_TYPE, content_type(path))], file.data).into_response()
}

fn placeholder() -> Response {
    (
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        PLACEHOLDER,
    )
        .into_response()
}

fn content_type(path: &str) -> &'static str {
    match path.rsplit('.').next().unwrap_or_default() {
        "html" => "text/html; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" | "map" => "application/json",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "ico" => "image/x-icon",
        "woff2" => "font/woff2",
        "woff" => "font/woff",
        "txt" => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}

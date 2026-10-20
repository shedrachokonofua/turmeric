//! The UI build, embedded at compile time and served under `/app`. The build
//! directory is optional: without it the server still starts and `/app` says
//! how to build the UI.

use axum::{
    Router,
    extract::Path,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use rust_embed::Embed;

#[derive(Embed)]
#[folder = "../../ui/build"]
#[allow_missing = true]
struct Ui;

const INDEX: &str = "index.html";
const PLACEHOLDER: &str = "<!doctype html>\n<meta charset=\"utf-8\">\n<title>Turmeric</title>\n<p>Turmeric UI not built: run bun run build in ui/</p>\n";

pub fn router<S: Clone + Send + Sync + 'static>() -> Router<S> {
    Router::new()
        .route("/app", get(index))
        .route("/app/", get(index))
        .route("/app/{*path}", get(asset))
}

/// The bare `/app` path is the SPA entry point, so it resolves like an empty
/// client route.
async fn index() -> Response {
    respond(resolve("", ui_exists))
}

async fn asset(Path(path): Path<String>) -> Response {
    respond(resolve(&path, ui_exists))
}

#[derive(Debug, PartialEq, Eq)]
enum Resolved<'a> {
    Asset(&'a str),
    NotFound,
    Placeholder,
}

/// Decides what `path` under `/app` serves. An embedded file is served as
/// itself. A missing path with a file extension is a 404, so a stale script
/// reference fails visibly instead of loading HTML as JavaScript. Any other
/// missing path is a client-side route and gets the app shell.
fn resolve<'a>(path: &'a str, exists: impl Fn(&str) -> bool) -> Resolved<'a> {
    if exists(path) {
        return Resolved::Asset(path);
    }
    if has_extension(path) {
        return Resolved::NotFound;
    }
    if exists(INDEX) {
        Resolved::Asset(INDEX)
    } else {
        Resolved::Placeholder
    }
}

fn ui_exists(path: &str) -> bool {
    Ui::get(path).is_some()
}

/// Only the final segment counts, so a dotted directory such as `release.1/route`
/// is still a client route.
fn has_extension(path: &str) -> bool {
    path.rsplit('/')
        .next()
        .is_some_and(|name| name.contains('.'))
}

fn respond(resolved: Resolved<'_>) -> Response {
    match resolved {
        Resolved::Asset(path) => serve(path),
        Resolved::NotFound => StatusCode::NOT_FOUND.into_response(),
        Resolved::Placeholder => placeholder(),
    }
}

fn serve(path: &str) -> Response {
    match Ui::get(path) {
        Some(file) => ([(header::CONTENT_TYPE, content_type(path))], file.data).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    fn files(names: &'static [&'static str]) -> impl Fn(&str) -> bool {
        move |path| names.contains(&path)
    }

    #[test]
    fn an_embedded_file_is_served_as_itself() {
        assert_eq!(
            resolve("app.js", files(&["app.js", INDEX])),
            Resolved::Asset("app.js")
        );
    }

    #[test]
    fn a_client_route_gets_the_app_shell() {
        assert_eq!(
            resolve("settings/keys", files(&[INDEX])),
            Resolved::Asset(INDEX)
        );
    }

    #[test]
    fn the_bare_app_path_gets_the_app_shell() {
        assert_eq!(resolve("", files(&[INDEX])), Resolved::Asset(INDEX));
    }

    #[test]
    fn a_dotted_directory_is_still_a_client_route() {
        assert_eq!(
            resolve("release.1/route", files(&[INDEX])),
            Resolved::Asset(INDEX)
        );
    }

    #[test]
    fn a_client_route_without_a_build_gets_the_placeholder() {
        assert_eq!(resolve("settings/keys", files(&[])), Resolved::Placeholder);
    }

    #[test]
    fn a_missing_file_with_an_extension_is_not_found_even_with_a_build() {
        assert_eq!(resolve("missing.js", files(&[INDEX])), Resolved::NotFound);
    }

    #[test]
    fn content_type_follows_the_extension() {
        assert_eq!(content_type("index.html"), "text/html; charset=utf-8");
        assert_eq!(
            content_type("assets/app.js"),
            "text/javascript; charset=utf-8"
        );
        assert_eq!(content_type("font.woff2"), "font/woff2");
        assert_eq!(content_type("LICENSE"), "application/octet-stream");
    }
}

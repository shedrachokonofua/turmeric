//! Embedded browser SDK asset.
//!
//! Serves the built IIFE SDK (`sdk/browser/dist/turmeric.iife.js`) at an
//! immutable content-hashed path: `/_turmeric/s/<16-hex-sha256>.js`.

use std::sync::OnceLock;

use axum::{
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use rust_embed::Embed;
use sha2::{Digest, Sha256, Sha384};

const IIFE_FILENAME: &str = "turmeric.iife.js";

#[derive(Embed)]
#[folder = "../../sdk/browser/dist"]
#[allow_missing = true]
struct SdkDist;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SdkAsset {
    pub path: String,
    pub integrity: String,
    pub bytes: &'static [u8],
}

/// Describe static asset bytes, computing its URL path and SRI integrity.
pub fn describe(bytes: &'static [u8]) -> SdkAsset {
    let sha256_prefix = {
        let digest = Sha256::digest(bytes);
        // First 16 lowercase hex characters (first 8 bytes)
        let mut hex = String::with_capacity(16);
        for byte in &digest[..8] {
            use std::fmt::Write;
            let _ = write!(hex, "{byte:02x}");
        }
        hex
    };

    let integrity = {
        let digest = Sha384::digest(bytes);
        let b64 = STANDARD.encode(digest);
        format!("sha384-{b64}")
    };

    SdkAsset {
        path: format!("/_turmeric/s/{sha256_prefix}.js"),
        integrity,
        bytes,
    }
}

/// Returns the embedded SDK asset if compiled into the binary.
pub fn sdk_asset() -> Option<&'static SdkAsset> {
    static ASSET: OnceLock<Option<SdkAsset>> = OnceLock::new();
    ASSET
        .get_or_init(|| {
            let file = SdkDist::get(IIFE_FILENAME)?;
            match file.data {
                std::borrow::Cow::Borrowed(bytes) => Some(describe(bytes)),
                std::borrow::Cow::Owned(_) => None,
            }
        })
        .as_ref()
}

/// Builds the HTTP response for an asset request under `/_turmeric/s/{file}`.
pub fn asset_response(asset: Option<&SdkAsset>, file: &str, head: bool) -> Response {
    let expected_file = match asset {
        Some(a) => match a.path.strip_prefix("/_turmeric/s/") {
            Some(f) => f,
            None => return StatusCode::NOT_FOUND.into_response(),
        },
        None => return StatusCode::NOT_FOUND.into_response(),
    };

    if file != expected_file {
        return StatusCode::NOT_FOUND.into_response();
    }

    let asset = asset.expect("checked above");

    let mut response = if head {
        StatusCode::OK.into_response()
    } else {
        asset.bytes.into_response()
    };

    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/javascript; charset=utf-8"),
    );
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=31536000, immutable"),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );

    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;

    const FIXTURE_BYTES: &[u8] = b"console.log('turmeric sdk');";

    #[test]
    fn describe_computes_expected_path_and_sri() {
        let asset = describe(FIXTURE_BYTES);
        // Verified with openssl / python sha256 and sha384
        assert_eq!(asset.path, "/_turmeric/s/3bd458d43f12523f.js");
        assert_eq!(
            asset.integrity,
            "sha384-yfp8axf5jr2lzF3KzR6d7FS/lJiGSe5sa0XhDYZXfBISl0RjEObRVY+8WgzksgpX"
        );
        assert_eq!(asset.bytes, FIXTURE_BYTES);
    }

    #[tokio::test]
    async fn asset_response_get_returns_exact_bytes_and_four_headers() {
        let asset = describe(FIXTURE_BYTES);
        let resp = asset_response(Some(&asset), "3bd458d43f12523f.js", false);

        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers().get(header::CONTENT_TYPE).unwrap(),
            "text/javascript; charset=utf-8"
        );
        assert_eq!(
            resp.headers().get(header::CACHE_CONTROL).unwrap(),
            "public, max-age=31536000, immutable"
        );
        assert_eq!(
            resp.headers().get(header::X_CONTENT_TYPE_OPTIONS).unwrap(),
            "nosniff"
        );
        assert_eq!(
            resp.headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .unwrap(),
            "*"
        );
        assert!(resp.headers().get(header::SET_COOKIE).is_none());

        let body_bytes = resp.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(body_bytes.as_ref(), FIXTURE_BYTES);
    }

    #[tokio::test]
    async fn asset_response_head_returns_headers_with_empty_body() {
        let asset = describe(FIXTURE_BYTES);
        let resp = asset_response(Some(&asset), "3bd458d43f12523f.js", true);

        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers().get(header::CONTENT_TYPE).unwrap(),
            "text/javascript; charset=utf-8"
        );
        assert_eq!(
            resp.headers().get(header::CACHE_CONTROL).unwrap(),
            "public, max-age=31536000, immutable"
        );
        assert_eq!(
            resp.headers().get(header::X_CONTENT_TYPE_OPTIONS).unwrap(),
            "nosniff"
        );
        assert_eq!(
            resp.headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .unwrap(),
            "*"
        );

        let body_bytes = resp.into_body().collect().await.unwrap().to_bytes();
        assert!(body_bytes.is_empty());
    }

    #[tokio::test]
    async fn asset_response_wrong_hash_or_non_js_returns_404() {
        let asset = describe(FIXTURE_BYTES);
        let resp_wrong_hash = asset_response(Some(&asset), "0000000000000000.js", false);
        assert_eq!(resp_wrong_hash.status(), StatusCode::NOT_FOUND);

        let resp_non_js = asset_response(Some(&asset), "3bd458d43f12523f.txt", false);
        assert_eq!(resp_non_js.status(), StatusCode::NOT_FOUND);

        let resp_empty = asset_response(Some(&asset), "", false);
        assert_eq!(resp_empty.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn asset_response_none_asset_returns_404() {
        let resp = asset_response(None, "3bd458d43f12523f.js", false);
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn router_serves_asset_get_and_head() {
        use axum::extract::Path;
        use axum::routing::get;
        use tower::ServiceExt;

        let asset = describe(FIXTURE_BYTES);
        let path = asset.path.clone();

        let app = axum::Router::new().route(
            "/_turmeric/s/{file}",
            get({
                let a = asset.clone();
                move |Path(file): Path<String>| async move { asset_response(Some(&a), &file, false) }
            })
            .head({
                let a = asset.clone();
                move |Path(file): Path<String>| async move { asset_response(Some(&a), &file, true) }
            }),
        );

        let req_get = axum::http::Request::builder()
            .method("GET")
            .uri(&path)
            .body(axum::body::Body::empty())
            .unwrap();
        let resp_get = app.clone().oneshot(req_get).await.unwrap();
        assert_eq!(resp_get.status(), StatusCode::OK);
        let body = resp_get.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(body.as_ref(), FIXTURE_BYTES);

        let req_head = axum::http::Request::builder()
            .method("HEAD")
            .uri(&path)
            .body(axum::body::Body::empty())
            .unwrap();
        let resp_head = app.oneshot(req_head).await.unwrap();
        assert_eq!(resp_head.status(), StatusCode::OK);
        let body = resp_head.into_body().collect().await.unwrap().to_bytes();
        assert!(body.is_empty());
    }
}

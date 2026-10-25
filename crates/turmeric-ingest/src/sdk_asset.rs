//! Embedded browser SDK assets.
//!
//! The build manifest names the injected classic entry and every current
//! content-addressed chunk. Each is served at `/_turmeric/s/<16 lowercase hex>.js`.

use std::sync::LazyLock;

use axum::{
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use rust_embed::Embed;
use serde::Deserialize;
use sha2::{Digest, Sha256, Sha384};

const MANIFEST_FILENAME: &str = "manifest.json";

#[derive(Embed)]
#[folder = "../../sdk/browser/dist/classic"]
#[allow_missing = true]
struct SdkDist;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SdkAsset {
    pub path: String,
    pub integrity: String,
    pub bytes: bytes::Bytes,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct Manifest {
    entry: String,
    outputs: Vec<String>,
}

/// Describe static asset bytes, computing its URL path and SRI integrity.
pub fn describe(bytes: &'static [u8]) -> SdkAsset {
    SdkAsset {
        path: format!("/_turmeric/s/{}.js", content_id(bytes)),
        integrity: integrity_of(bytes),
        bytes: bytes::Bytes::from_static(bytes),
    }
}

/// The injected classic entry selected by the current build manifest.
pub fn sdk_asset() -> Option<&'static SdkAsset> {
    let manifest = manifest()?;
    ASSETS
        .iter()
        .find(|asset| asset.path == format!("/_turmeric/s/{}", manifest.entry))
}

/// Every current embedded JavaScript output, including the entry and lazy chunks.
pub fn assets() -> &'static [SdkAsset] {
    &ASSETS
}

static ASSETS: LazyLock<Vec<SdkAsset>> = LazyLock::new(|| {
    manifest()
        .map(|manifest| {
            manifest
                .outputs
                .iter()
                .filter_map(|name| embedded(name))
                .collect()
        })
        .unwrap_or_default()
});

fn manifest() -> Option<&'static Manifest> {
    static MANIFEST: LazyLock<Option<Manifest>> = LazyLock::new(|| {
        let file = SdkDist::get(MANIFEST_FILENAME)?;
        serde_json::from_slice(&file.data).ok()
    });
    MANIFEST.as_ref()
}

fn embedded(name: &str) -> Option<SdkAsset> {
    let bytes = match SdkDist::get(name)?.data {
        std::borrow::Cow::Borrowed(bytes) => bytes::Bytes::from_static(bytes),
        std::borrow::Cow::Owned(bytes) => bytes::Bytes::from(bytes),
    };
    let asset = SdkAsset {
        path: format!("/_turmeric/s/{}.js", content_id(&bytes)),
        integrity: integrity_of(&bytes),
        bytes,
    };
    (asset.path == format!("/_turmeric/s/{name}")).then_some(asset)
}

/// Builds the HTTP response for one known asset under `/_turmeric/s/{file}`.
pub fn asset_response(assets: &[SdkAsset], file: &str, head: bool) -> Response {
    let Some(asset) = assets
        .iter()
        .find(|asset| asset.path == format!("/_turmeric/s/{file}"))
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut response = if head {
        StatusCode::OK.into_response()
    } else {
        asset.bytes.clone().into_response()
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

fn content_id(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    digest[..8]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn integrity_of(bytes: &[u8]) -> String {
    format!("sha384-{}", STANDARD.encode(Sha384::digest(bytes)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;

    const FIXTURE_BYTES: &[u8] = b"console.log('turmeric sdk');";

    #[test]
    fn describe_computes_expected_path_and_sri() {
        let asset = describe(FIXTURE_BYTES);
        assert_eq!(asset.path, "/_turmeric/s/3bd458d43f12523f.js");
        assert_eq!(
            asset.integrity,
            "sha384-yfp8axf5jr2lzF3KzR6d7FS/lJiGSe5sa0XhDYZXfBISl0RjEObRVY+8WgzksgpX"
        );
    }

    #[tokio::test]
    async fn known_assets_serve_get_and_head_and_unknown_assets_404() {
        let first = describe(FIXTURE_BYTES);
        let second = describe(b"optional");
        let assets = [first.clone(), second];
        let file = first.path.trim_start_matches("/_turmeric/s/");
        let response = asset_response(&assets, file, false);
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get(header::CACHE_CONTROL).unwrap(),
            "public, max-age=31536000, immutable"
        );
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(body.as_ref(), FIXTURE_BYTES);

        let head = asset_response(&assets, file, true);
        assert_eq!(head.status(), StatusCode::OK);
        assert!(
            head.into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .is_empty()
        );
        assert_eq!(
            asset_response(&assets, "missing.js", false).status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            asset_response(&[], file, false).status(),
            StatusCode::NOT_FOUND
        );
    }
}

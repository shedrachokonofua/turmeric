//! Authenticated release objects; names are local object keys, never URLs to fetch.
use axum::{
    Json,
    body::to_bytes,
    extract::{Path, Request, State},
    http::StatusCode,
};
use serde::Serialize;
use turmeric_objects::{Storage, sourcemap_key};

use crate::{AppState, Problem};

/// Maximum raw map size. The symbolicator must apply the same input cap.
pub const MAX_MAP_BYTES: usize = 16 * 1024 * 1024;

#[derive(Serialize)]
pub struct MapEntry {
    path: String,
    size: u64,
}

fn authorize(state: &AppState, project: &str) -> Result<(), Problem> {
    if project != state.project_id.as_ref() {
        return Err(Problem::forbidden());
    }
    Ok(())
}

fn key(project: &str, release: &str, path: &str) -> Result<String, Problem> {
    sourcemap_key(project, release, path).map_err(|error| Problem::bad_request(error.to_string()))
}

fn storage(state: &AppState) -> Result<&Storage, Problem> {
    state.objects.as_ref().ok_or_else(Problem::internal)
}

fn storage_error(error: turmeric_objects::Error) -> Problem {
    tracing::warn!(%error, "sourcemap object operation failed");
    Problem::internal()
}

pub async fn put(
    State(state): State<AppState>,
    Path((project, release, path)): Path<(String, String, String)>,
    request: Request,
) -> Result<StatusCode, Problem> {
    authorize(&state, &project)?;
    let key = key(&project, &release, &path)?;
    let storage = storage(&state)?;
    let body = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        to_bytes(request.into_body(), MAX_MAP_BYTES),
    )
    .await
    .map_err(|_| Problem {
        status: StatusCode::REQUEST_TIMEOUT,
        title: "Request Timeout",
        detail: "sourcemap upload timed out".into(),
    })?
    .map_err(|error| {
        use std::error::Error as _;
        if error
            .source()
            .is_some_and(|source| source.is::<http_body_util::LengthLimitError>())
        {
            Problem {
                status: StatusCode::PAYLOAD_TOO_LARGE,
                title: "Content Too Large",
                detail: format!("sourcemap exceeds {MAX_MAP_BYTES} bytes"),
            }
        } else {
            Problem::bad_request("cannot read sourcemap upload")
        }
    })?;
    storage
        .put(&key, body, Some("application/json"))
        .await
        .map_err(storage_error)?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn list(
    State(state): State<AppState>,
    Path((project, release)): Path<(String, String)>,
) -> Result<Json<Vec<MapEntry>>, Problem> {
    authorize(&state, &project)?;
    // Derive the release prefix through the same validation as individual keys.
    let key = key(&project, &release, "_")?;
    let prefix = &key[..key.len() - 1];
    let mut maps: Vec<_> = storage(&state)?
        .list(prefix)
        .await
        .map_err(storage_error)?
        .into_iter()
        .filter_map(|entry| {
            entry.key.strip_prefix(prefix).map(|path| MapEntry {
                path: path.to_owned(),
                size: entry.size,
            })
        })
        .collect();
    maps.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    Ok(Json(maps))
}

pub async fn delete(
    State(state): State<AppState>,
    Path((project, release, path)): Path<(String, String, String)>,
) -> Result<StatusCode, Problem> {
    authorize(&state, &project)?;
    let key = key(&project, &release, &path)?;
    storage(&state)?.delete(&key).await.map_err(storage_error)?;
    Ok(StatusCode::NO_CONTENT)
}

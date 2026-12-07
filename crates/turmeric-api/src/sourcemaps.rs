//! Authenticated release objects; names are local object keys, never URLs to fetch.
use axum::{
    Extension, Json,
    body::to_bytes,
    extract::{Path, Query, Request, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use turmeric_control::{AuditDetails, Principal, Role, Scope};
use turmeric_objects::{Storage, sourcemap_key};

use crate::{AppState, Problem};

/// Maximum raw map size. The symbolicator must apply the same input cap.
pub const MAX_MAP_BYTES: usize = 16 * 1024 * 1024;
/// Default number of maps one list response returns.
const DEFAULT_LIMIT: usize = 100;
/// S3's `max-keys` ceiling; a request never asks for more than one page.
const MAX_LIMIT: usize = 1000;

#[derive(Debug, Serialize)]
pub struct MapEntry {
    path: String,
    size: u64,
}

#[derive(Debug, Deserialize)]
pub struct ListParams {
    limit: Option<u32>,
    cursor: Option<String>,
}

#[derive(Debug, Serialize)]
struct MapsPage {
    maps: Vec<MapEntry>,
    next_cursor: Option<String>,
}

/// A continuation for one authenticated release prefix. The prefix digest is
/// checked on every page, so a cursor minted for another project or release
/// cannot be replayed against this one.
#[derive(Debug)]
struct Cursor {
    prefix_digest: [u8; 32],
    token: String,
}

impl Cursor {
    fn encode(prefix: &str, token: &str) -> String {
        let digest = prefix_digest(prefix);
        let mut bytes = Vec::with_capacity(32 + token.len());
        bytes.extend_from_slice(&digest);
        bytes.extend_from_slice(token.as_bytes());
        URL_SAFE_NO_PAD.encode(bytes)
    }

    fn decode(raw: &str) -> Result<Self, Problem> {
        let invalid = || Problem::bad_request("cursor is not a valid cursor");
        let bytes = URL_SAFE_NO_PAD.decode(raw).map_err(|_| invalid())?;
        let (digest, token) = bytes.split_at_checked(32).ok_or_else(invalid)?;
        if token.is_empty() {
            return Err(invalid());
        }
        let token = std::str::from_utf8(token).map_err(|_| invalid())?;
        Ok(Self {
            prefix_digest: digest.try_into().map_err(|_| invalid())?,
            token: token.to_owned(),
        })
    }
}

fn prefix_digest(prefix: &str) -> [u8; 32] {
    Sha256::digest(prefix.as_bytes()).into()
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
    principal: Option<Extension<Principal>>,
    Path((project, release, path)): Path<(String, String, String)>,
    request: Request,
) -> Result<StatusCode, Problem> {
    let resolved = crate::access::project(
        &state,
        principal.as_ref(),
        &project,
        Role::Member,
        Scope::SourcemapsWrite,
    )
    .await?;
    let key = key(&project, &release, &path)?;
    let storage = storage(&state)?;
    let body = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        to_bytes(request.into_body(), MAX_MAP_BYTES),
    )
    .await
    .map_err(|_| {
        Problem::new(
            StatusCode::REQUEST_TIMEOUT,
            "Request Timeout",
            "sourcemap upload timed out",
        )
    })?
    .map_err(|error| {
        use std::error::Error as _;
        if error
            .source()
            .is_some_and(|source| source.is::<http_body_util::LengthLimitError>())
        {
            Problem::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "Content Too Large",
                format!("sourcemap exceeds {MAX_MAP_BYTES} bytes"),
            )
        } else {
            Problem::bad_request("cannot read sourcemap upload")
        }
    })?;
    let audit = crate::access::begin_audit(
        &state,
        resolved.as_ref(),
        principal.as_ref(),
        AuditDetails::SourcemapStored,
    )
    .await?;
    storage
        .put(&key, body, Some("application/json"))
        .await
        .map_err(storage_error)?;
    crate::access::commit_audit(audit).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn query_sourcemaps(
    state: &AppState,
    principal: &Principal,
    project_id: uuid::Uuid,
    release: &str,
    limit: Option<u32>,
    cursor: Option<&str>,
) -> Result<serde_json::Value, Problem> {
    let project = state
        .control
        .resolve_project(project_id, principal, Role::Viewer, Scope::ProjectsRead)
        .await?;
    let limit = parse_limit(limit)?;
    let cursor = cursor.map(Cursor::decode).transpose()?;
    let key = key(&project.ch_project_id, release, "_")?;
    let prefix = &key[..key.len() - 1];
    if let Some(cursor) = &cursor
        && cursor.prefix_digest != prefix_digest(prefix)
    {
        return Err(Problem::not_found_detail(
            "cursor is not valid for this release",
        ));
    }
    let page = storage(state)?
        .list_page(
            prefix,
            limit,
            cursor.as_ref().map(|cursor| cursor.token.as_str()),
        )
        .await
        .map_err(storage_error)?;
    let maps: Vec<MapEntry> = page
        .entries
        .into_iter()
        .filter_map(|entry| {
            entry.key.strip_prefix(prefix).map(|path| MapEntry {
                path: path.to_owned(),
                size: entry.size,
            })
        })
        .collect();
    let next_cursor = page
        .next_continuation
        .as_deref()
        .map(|token| Cursor::encode(prefix, token));
    Ok(serde_json::to_value(MapsPage { maps, next_cursor }).unwrap_or_default())
}

pub async fn list(
    State(state): State<AppState>,
    principal: Option<Extension<Principal>>,
    Path((project, release)): Path<(String, String)>,
    Query(params): Query<ListParams>,
) -> Result<Response, Problem> {
    crate::access::project(
        &state,
        principal.as_ref(),
        &project,
        Role::Viewer,
        Scope::SourcemapsWrite,
    )
    .await?;
    let limit = parse_limit(params.limit)?;
    let cursor = params.cursor.as_deref().map(Cursor::decode).transpose()?;
    // Derive the release prefix through the same validation as individual keys.
    let key = key(&project, &release, "_")?;
    let prefix = &key[..key.len() - 1];
    if let Some(cursor) = &cursor
        && cursor.prefix_digest != prefix_digest(prefix)
    {
        return Err(Problem::not_found_detail(
            "cursor is not valid for this release",
        ));
    }
    let page = storage(&state)?
        .list_page(
            prefix,
            limit,
            cursor.as_ref().map(|cursor| cursor.token.as_str()),
        )
        .await
        .map_err(storage_error)?;
    let maps = page
        .entries
        .into_iter()
        .filter_map(|entry| {
            entry.key.strip_prefix(prefix).map(|path| MapEntry {
                path: path.to_owned(),
                size: entry.size,
            })
        })
        .collect();
    let next_cursor = page
        .next_continuation
        .as_deref()
        .map(|token| Cursor::encode(prefix, token));
    Ok(Json(MapsPage { maps, next_cursor }).into_response())
}

fn parse_limit(raw: Option<u32>) -> Result<usize, Problem> {
    let limit = raw.map(|limit| limit as usize).unwrap_or(DEFAULT_LIMIT);
    if (1..=MAX_LIMIT).contains(&limit) {
        Ok(limit)
    } else {
        Err(Problem::bad_request(format!(
            "limit must be between 1 and {MAX_LIMIT}"
        )))
    }
}

pub async fn delete(
    State(state): State<AppState>,
    principal: Option<Extension<Principal>>,
    Path((project, release, path)): Path<(String, String, String)>,
) -> Result<StatusCode, Problem> {
    let resolved = crate::access::project(
        &state,
        principal.as_ref(),
        &project,
        Role::Member,
        Scope::SourcemapsWrite,
    )
    .await?;
    let key = key(&project, &release, &path)?;
    let audit = crate::access::begin_audit(
        &state,
        resolved.as_ref(),
        principal.as_ref(),
        AuditDetails::SourcemapDeleted,
    )
    .await?;
    storage(&state)?.delete(&key).await.map_err(storage_error)?;
    crate::access::commit_audit(audit).await?;
    Ok(StatusCode::NO_CONTENT)
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_round_trips_through_its_encoding() {
        let encoded = Cursor::encode("sourcemaps/dev/1.2.3/", "opaque token");
        let cursor = Cursor::decode(&encoded).expect("decodes");
        assert_eq!(cursor.prefix_digest, prefix_digest("sourcemaps/dev/1.2.3/"));
        assert_eq!(cursor.token, "opaque token");
    }

    #[test]
    fn cursor_encodes_as_url_safe_text_without_padding() {
        let encoded = Cursor::encode("sourcemaps/dev/1.2.3/", "token/with+chars");
        assert!(
            encoded
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_'),
            "{encoded}"
        );
    }

    #[test]
    fn a_cursor_that_is_not_base64_is_a_bad_request() {
        let problem = Cursor::decode("not base64!").expect_err("rejected");
        assert_eq!(problem.status_code(), StatusCode::BAD_REQUEST);
    }

    #[test]
    fn a_cursor_of_the_wrong_length_is_a_bad_request() {
        let problem = Cursor::decode(&URL_SAFE_NO_PAD.encode([0; 16])).expect_err("rejected");
        assert_eq!(problem.status_code(), StatusCode::BAD_REQUEST);
    }
}

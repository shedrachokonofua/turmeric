//! The IaC HTTP conventions every control resource shares (spec §11): strong
//! ETags from stored versions, `If-Match` preconditions, the
//! `X-Turmeric-Managed-By` marker and the one response shape for a single
//! resource. The rules themselves live in `turmeric_control::iac`.

use axum::{
    Json,
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde_json::Value;
use turmeric_control::{IfMatch, Precondition};

use crate::Problem;

/// The owner marker a request presents for a managed resource.
pub(crate) const MANAGED_BY: &str = "x-turmeric-managed-by";

/// Reads `If-Match` and `X-Turmeric-Managed-By`. Absent headers mean no
/// precondition and no marker.
pub(crate) fn precondition(headers: &HeaderMap) -> Result<Precondition, Problem> {
    Ok(Precondition {
        if_match: if_match(headers)?,
        marker: marker(headers)?,
    })
}

/// `*` matches any version, but only as the whole value: a list holding it is
/// malformed. A strong list `"<version>", ...` names each version. Weak and
/// malformed members name none, so the library answers 412.
fn if_match(headers: &HeaderMap) -> Result<Option<IfMatch>, Problem> {
    let mut values = Vec::new();
    for value in headers.get_all(header::IF_MATCH) {
        values.push(
            value
                .to_str()
                .map_err(|_| Problem::bad_request("If-Match must be ASCII"))?,
        );
    }
    if values.is_empty() {
        return Ok(None);
    }
    let joined = values.join(",");
    if joined.trim() == "*" {
        return Ok(Some(IfMatch::Any));
    }
    let mut tags = Vec::new();
    let mut malformed = false;
    for tag in joined.split(',').map(str::trim) {
        // An entity tag is opaque, but only a strong tag can match: a weak one
        // (`W/"..."`) or an unquoted value names nothing, and a list holding one
        // matches nothing either. The payload is compared byte for byte; a bare
        // version from an older tag format names no current resource.
        match tag
            .strip_prefix('"')
            .and_then(|rest| rest.strip_suffix('"'))
        {
            Some(payload) if !payload.is_empty() => tags.push(payload.to_owned()),
            _ => malformed = true,
        }
    }
    Ok(Some(IfMatch::Tags(if malformed {
        Vec::new()
    } else {
        tags
    })))
}

fn marker(headers: &HeaderMap) -> Result<Option<String>, Problem> {
    headers
        .get(MANAGED_BY)
        .map(|value| {
            value
                .to_str()
                .map(str::to_owned)
                .map_err(|_| Problem::bad_request("X-Turmeric-Managed-By must be ASCII"))
        })
        .transpose()
}

/// The strong entity tag of a stored representation: the resource identity and
/// its version, quoted. The identity keeps a reused natural key's version-one
/// tag from naming a different row.
pub(crate) fn etag(identity: impl std::fmt::Display, version: i64) -> HeaderValue {
    HeaderValue::from_str(&format!(
        "\"{}\"",
        turmeric_control::etag_tag(identity, version)
    ))
    .expect("a quoted identity and version is a valid header value")
}

/// The identity inside a resource body's tag: the row id, or the project and kid
/// for a signing key (which has no id of its own), or the nested project id for
/// a project document.
fn etag_identity(body: &Value) -> String {
    if let Some(id) = body.get("id").and_then(Value::as_str) {
        return id.to_owned();
    }
    if let (Some(project), Some(kid)) = (
        body.get("project_id").and_then(Value::as_str),
        body.get("kid").and_then(Value::as_str),
    ) {
        return format!("{project}/{kid}");
    }
    if let Some(id) = body
        .get("project")
        .and_then(|project| project.get("id"))
        .and_then(Value::as_str)
    {
        return id.to_owned();
    }
    unreachable!("every control representation carries an identity")
}

/// One resource with its ETag: 200, or 201 with `Location` when this request
/// created it.
pub(crate) fn resource(
    created: bool,
    location: Option<String>,
    version: i64,
    body: Value,
) -> Response {
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    let identity = etag_identity(&body);
    let mut response = (status, Json(body)).into_response();
    let headers = response.headers_mut();
    headers.insert(header::ETAG, etag(identity, version));
    if let Some(location) = location.and_then(|location| HeaderValue::from_str(&location).ok()) {
        headers.insert(header::LOCATION, location);
    }
    response
}

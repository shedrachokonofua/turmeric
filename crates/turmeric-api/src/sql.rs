//! `POST /api/v1/projects/{project}/sql` (spec §11).
//!
//! The statement runs as the authenticated project's ClickHouse reader from
//! the mounted [`turmeric_chaccess::ReaderFactory`]. Read-only comes from that
//! user's `readonly = 1` profile, not from parsing the statement. This module
//! only refuses an empty body and more than one statement, and it never
//! rewrites the SQL. A missing reader fails closed. Profile and quota limits
//! come back as RFC 9457 problems whose detail quotes neither the statement
//! nor the ClickHouse exception text.
//!
//! A member or service account with any policy assignment is refused until
//! the revision-bound restricted-reader capability lands. The general project
//! reader would expose hidden columns, raw JSON and rows outside mandatory
//! views, and rewriting the statement would not cover derived or materialized
//! paths. Platform tokens have no assignment subject. Once that capability
//! exists this route consumes it instead of the general project reader.

use std::sync::LazyLock;
use std::time::Instant;

use axum::{
    Extension, Json, Router,
    extract::{Path, State, rejection::PathRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
};
use bytes::Bytes;
use serde_json::{Value, json};
use tokio::sync::Semaphore;
use turmeric_control::{Principal, Role, Scope};
use uuid::Uuid;

use crate::{AppState, Problem, problem_document};

/// Statements longer than this are refused before they reach ClickHouse.
/// The profile still bounds execution of anything under the cap.
const MAX_STATEMENT_BYTES: usize = 256 * 1024;
/// Rows copied into the response. The `turmeric_ro` profile's
/// `max_result_rows` (ten million) remains the hard ceiling. This is the
/// route's own bound, and a breach is not reported as that profile limit.
const MAX_RESPONSE_ROWS: usize = 10_000;
/// Bytes copied from the ClickHouse response before it is parsed. One wide
/// row has no newline, so a row cap alone does not bound the allocation.
const MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
/// Statements in flight in this process. The insight scheduler's global
/// default is the same number; this counter is separate because that
/// scheduler only admits a queued job. A full cap rejects. It does not queue
/// and it does not change this route's 200 response.
const MAX_CONCURRENT: usize = 16;

static ADMISSION: LazyLock<Semaphore> = LazyLock::new(|| Semaphore::new(MAX_CONCURRENT));

/// Reusable entry point for the MCP `raw_sql` tool: applies the exact same
/// authorization, restricted-access refusal, admission semaphore, statement
/// validation, and ClickHouse `turmeric_ro` execution as `POST .../sql`.
pub(crate) async fn execute_sql_json(
    state: &AppState,
    principal: &Principal,
    project_id: Uuid,
    raw_sql: &str,
) -> Result<Value, Problem> {
    let project = state
        .control
        .resolve_project(project_id, principal, Role::Viewer, Scope::SqlRead)
        .await?;
    if principal.actor.access_subject().is_some() {
        let access = state
            .control
            .resolve_effective_access(principal, project.id)
            .await?;
        if !matches!(access.scope, turmeric_query::EffectiveScope::Unrestricted) {
            return Err(Problem::restricted_unavailable());
        }
    }
    if raw_sql.len() > MAX_STATEMENT_BYTES {
        return Err(Problem::bad_request(format!(
            "sql must be at most {MAX_STATEMENT_BYTES} bytes"
        )));
    }
    let trimmed = raw_sql.trim();
    if trimmed.is_empty() {
        return Err(Problem::bad_request("sql must not be empty"));
    }
    if !single_statement(trimmed) {
        return Err(Problem::bad_request("sql must be a single statement"));
    }
    let reader = state.project_reader(&project.ch_project_id)?;
    let started = Instant::now();
    let permit = ADMISSION.try_acquire().map_err(|_| too_many())?;
    let outcome = run(reader.client(), trimmed).await;
    drop(permit);
    match outcome {
        Ok(result) => {
            state.metrics.record_sql(started.elapsed(), "ok");
            Ok(result)
        }
        Err(SqlFailure::ClickHouse(error)) => {
            let class = classify(&error);
            tracing::warn!(class = class.code, "mcp: raw sql refused by clickhouse");
            state.metrics.record_sql(started.elapsed(), class.code);
            Err(Problem::new(class.status, class.title, class.detail))
        }
        Err(SqlFailure::Problem(problem)) => {
            state.metrics.record_sql(started.elapsed(), "query_failed");
            Err(problem)
        }
    }
}

pub fn routes() -> Router<AppState> {
    Router::new().route("/api/v1/projects/{project}/sql", post(execute))
}

/// `POST /api/v1/projects/{project}/sql`. The body is `{"sql":"<statement>"}`.
/// Success is `{"columns":[...],"rows":[...]}`. A profile or quota refusal is
/// an RFC 9457 problem.
async fn execute(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
    body: Bytes,
) -> Result<Response, Problem> {
    let project_id = path
        .map(|Path(id)| id)
        .map_err(|error| Problem::bad_request(error.body_text()))?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Viewer, Scope::SqlRead)
        .await?;
    // A member or service account with any policy assignment must never run
    // the general project reader: it would expose hidden columns, raw JSON and
    // rows outside the mandatory views. The revision-bound restricted
    // capability (mounted restricted credentials plus live authority) has not
    // landed, so refuse instead of widening the principal's access. The check
    // runs per request, so assigning a policy also closes a token issued
    // before the assignment. A platform token has no assignment subject
    // (spec §10), so it cannot be restricted.
    if principal.actor.access_subject().is_some() {
        let access = state
            .control
            .resolve_effective_access(&principal, project.id)
            .await?;
        if !matches!(access.scope, turmeric_query::EffectiveScope::Unrestricted) {
            return Err(Problem::restricted_unavailable());
        }
    }
    let statement = statement(&body)?;
    let reader = state.project_reader(&project.ch_project_id)?;
    let started = Instant::now();
    let permit = ADMISSION.try_acquire().map_err(|_| too_many())?;
    let response = match run(reader.client(), &statement).await {
        Ok(result) => {
            state.metrics.record_sql(started.elapsed(), "ok");
            Ok(Json(result).into_response())
        }
        Err(SqlFailure::ClickHouse(error)) => {
            // The exception text can echo the statement. Classify it, then
            // log only the class, never the body.
            let class = classify(&error);
            tracing::warn!(class = class.code, "api: raw sql refused by clickhouse");
            state.metrics.record_sql(started.elapsed(), class.code);
            Ok(problem_document(
                class.status,
                json!({
                    "type": format!("urn:turmeric:sql:{}", class.code),
                    "title": class.title,
                    "status": class.status.as_u16(),
                    "detail": class.detail,
                    "code": class.code,
                }),
            ))
        }
        Err(SqlFailure::Problem(problem)) => {
            state.metrics.record_sql(started.elapsed(), "query_failed");
            Err(problem)
        }
    };
    drop(permit);
    response
}

fn too_many() -> Problem {
    Problem::too_many(format!(
        "at most {MAX_CONCURRENT} raw SQL statements run at once"
    ))
}

fn statement(body: &Bytes) -> Result<String, Problem> {
    let value: Value = serde_json::from_slice(body)
        .map_err(|_| Problem::bad_request("body must be a JSON object with sql"))?;
    let Value::Object(object) = value else {
        return Err(Problem::bad_request("body must be a JSON object with sql"));
    };
    if object.len() != 1 || !object.contains_key("sql") {
        return Err(Problem::bad_request("body must contain only sql"));
    }
    let Some(sql) = object["sql"].as_str() else {
        return Err(Problem::bad_request("sql must be a string"));
    };
    if sql.len() > MAX_STATEMENT_BYTES {
        return Err(Problem::bad_request(format!(
            "sql must be at most {MAX_STATEMENT_BYTES} bytes"
        )));
    }
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return Err(Problem::bad_request("sql must not be empty"));
    }
    // ClickHouse runs every statement in a multi-statement body. Reject that
    // here; readonly=1 still refuses anything that is not a read.
    if !single_statement(trimmed) {
        return Err(Problem::bad_request("sql must be a single statement"));
    }
    Ok(trimmed.to_owned())
}

/// `true` when `sql` holds one statement. A semicolon inside a quote, a
/// comment, or a dollar-quoted body is not a separator. A trailing comment
/// after the one semicolon is still one statement. This walks bytes: a
/// dollar-quoted body may contain non-ASCII, and slicing the string inside
/// such a character panics. This is not a read-only check.
fn single_statement(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut index = 0;
    let mut quote: Option<u8> = None;
    let mut dollar: Option<(usize, usize)> = None;
    let mut line_comment = false;
    let mut block_comment = false;
    while index < bytes.len() {
        let byte = bytes[index];
        if line_comment {
            if byte == b'\n' {
                line_comment = false;
            }
            index += 1;
            continue;
        }
        if block_comment {
            if byte == b'*' && bytes.get(index + 1) == Some(&b'/') {
                block_comment = false;
                index += 2;
                continue;
            }
            index += 1;
            continue;
        }
        if let Some((tag_at, tag_len)) = dollar {
            if bytes[index..].starts_with(&bytes[tag_at..tag_at + tag_len]) {
                index += tag_len;
                dollar = None;
                continue;
            }
            index += 1;
            continue;
        }
        if let Some(mark) = quote {
            if byte == b'\\' {
                index = (index + 2).min(bytes.len());
                continue;
            }
            if byte == mark {
                quote = None;
            }
            index += 1;
            continue;
        }
        match byte {
            b'\'' | b'"' | b'`' => {
                quote = Some(byte);
                index += 1;
            }
            b'[' | b']' => index += 1,
            b'$' => {
                let rest = &bytes[index..];
                let end = rest[1..]
                    .iter()
                    .position(|item| *item == b'$')
                    .map(|offset| offset + 1)
                    .filter(|end| {
                        rest[1..*end]
                            .iter()
                            .all(|item| item.is_ascii_alphanumeric() || *item == b'_')
                    });
                match end {
                    Some(end) => {
                        dollar = Some((index, end + 1));
                        index += end + 1;
                    }
                    None => index += 1,
                }
            }
            b'-' if bytes.get(index + 1) == Some(&b'-') => {
                line_comment = true;
                index += 2;
            }
            b'/' if bytes.get(index + 1) == Some(&b'*') => {
                block_comment = true;
                index += 2;
            }
            b';' => {
                if !trailing_is_comment(&bytes[index + 1..]) {
                    return false;
                }
                break;
            }
            _ => index += 1,
        }
    }
    true
}

/// `true` when `rest` is empty, whitespace, or a comment and nothing else.
fn trailing_is_comment(mut rest: &[u8]) -> bool {
    loop {
        rest = trim_ascii_start(rest);
        if rest.is_empty() {
            return true;
        }
        if rest.starts_with(b"--") {
            match rest.iter().position(|byte| *byte == b'\n') {
                Some(at) => rest = &rest[at + 1..],
                None => return true,
            }
            continue;
        }
        if rest.starts_with(b"/*") {
            match rest.windows(2).position(|pair| pair == b"*/") {
                Some(at) => rest = &rest[at + 2..],
                None => return true,
            }
            continue;
        }
        return false;
    }
}

fn trim_ascii_start(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .unwrap_or(bytes.len());
    &bytes[start..]
}

enum SqlFailure {
    ClickHouse(String),
    Problem(Problem),
}

struct SqlClass {
    code: &'static str,
    title: &'static str,
    status: StatusCode,
    detail: &'static str,
}

async fn run(reader: &clickhouse::Client, statement: &str) -> Result<Value, SqlFailure> {
    // `query_raw` sends the statement verbatim: `query` treats `?` as a bind
    // placeholder and rewrites `??`. FORMAT JSON names every column in `meta`,
    // in projection order, including when `data` is empty. JSONEachRow cannot.
    let mut cursor = reader
        .query_raw(statement)
        .fetch_bytes("JSON")
        .map_err(clickhouse_failure)?;
    let mut raw = Vec::new();
    loop {
        match cursor.next().await {
            Ok(Some(chunk)) => {
                if raw.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
                    return Err(SqlFailure::Problem(response_too_large()));
                }
                raw.extend_from_slice(&chunk);
            }
            Ok(None) => break,
            Err(error) => return Err(clickhouse_failure(error)),
        }
    }
    let parsed: Value = serde_json::from_slice(&raw).map_err(|error| {
        tracing::error!(error = %error, "api: raw sql response is not JSON");
        SqlFailure::Problem(Problem::internal())
    })?;
    let meta = parsed
        .get("meta")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            tracing::error!("api: raw sql response has no meta");
            SqlFailure::Problem(Problem::internal())
        })?;
    let data = parsed
        .get("data")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            tracing::error!("api: raw sql response has no data");
            SqlFailure::Problem(Problem::internal())
        })?;
    if data.len() > MAX_RESPONSE_ROWS {
        return Err(SqlFailure::Problem(response_too_large()));
    }
    let columns: Vec<Value> = meta
        .iter()
        .filter_map(|column| column.get("name").and_then(Value::as_str))
        .map(|name| json!({"name": name}))
        .collect();
    Ok(json!({ "columns": columns, "rows": data }))
}

fn response_too_large() -> Problem {
    Problem::result_too_large(format!(
        "the result exceeds {MAX_RESPONSE_ROWS} rows or {MAX_RESPONSE_BYTES} bytes"
    ))
}

fn clickhouse_failure(error: clickhouse::error::Error) -> SqlFailure {
    match error {
        clickhouse::error::Error::BadResponse(body) => SqlFailure::ClickHouse(body),
        other => {
            tracing::error!(error = %other, "api: raw sql transport failed");
            SqlFailure::Problem(Problem::internal())
        }
    }
}

/// Classifies a ClickHouse exception by the code at the start of the body.
/// Later text can echo the statement, so a code anywhere else is not a match.
fn classify(body: &str) -> SqlClass {
    let code = body
        .strip_prefix("Code: ")
        .and_then(|rest| rest.split(['.', ' ', ':']).next())
        .unwrap_or("");
    match code {
        // readonly=1 refuses a setting change (164). An INSERT the reader was
        // never granted is 497 before the profile is consulted. Both are the
        // reader's read-only refusal; ClickHouse, not this parser, decides.
        "164" | "497" => SqlClass {
            code: "readonly",
            title: "Read-only query required",
            status: StatusCode::BAD_REQUEST,
            detail: "the project reader refused the statement",
        },
        // max_execution_time (profile, 120s) is 159. sleep() past ClickHouse's
        // own 3s cap is 160 (TOO_SLOW) and never reaches the profile, so both
        // are the time limit.
        "159" | "160" => SqlClass {
            code: "timeout",
            title: "Query time limit exceeded",
            status: StatusCode::UNPROCESSABLE_ENTITY,
            detail: "the query exceeded the project reader's execution time limit",
        },
        // max_rows_to_read, max_result_rows.
        "158" | "396" => SqlClass {
            code: "too_many_rows",
            title: "Query row limit exceeded",
            status: StatusCode::UNPROCESSABLE_ENTITY,
            detail: "the query exceeded the project reader's row limit",
        },
        // max_memory_usage.
        "241" => SqlClass {
            code: "memory_limit",
            title: "Query memory limit exceeded",
            status: StatusCode::UNPROCESSABLE_ENTITY,
            detail: "the query exceeded the project reader's memory limit",
        },
        // QUOTA_EXCEEDED.
        "201" => SqlClass {
            code: "quota",
            title: "Query quota exceeded",
            status: StatusCode::TOO_MANY_REQUESTS,
            detail: "the project reader's quota is exhausted",
        },
        _ => SqlClass {
            code: "query_failed",
            title: "Query failed",
            status: StatusCode::BAD_REQUEST,
            detail: "the query failed",
        },
    }
}

#[cfg(test)]
mod tests {
    use super::{classify, single_statement};

    #[test]
    fn one_statement_is_accepted() {
        for sql in [
            "SELECT 1",
            "SELECT 1;",
            "  SELECT 1 ;  ",
            "SELECT ';'",
            "SELECT \"a;b\"",
            "SELECT `weird;name`",
            "SELECT '-- not a comment'",
            "SELECT 1 -- trailing; still one\n",
            "SELECT 1 /* ; */",
            "SELECT $$ a ; b $$",
            "SELECT $tag$ a ; b $tag$",
            "SELECT $$ésecret$$",
            "SELECT [']', ';']",
            "SELECT 1; -- explanation",
            "SELECT 1; /* done */",
        ] {
            assert!(single_statement(sql.trim()), "{sql}");
        }
    }

    #[test]
    fn a_second_statement_is_rejected() {
        for sql in [
            "SELECT 1; SELECT 2",
            "SELECT 1; DROP TABLE turmeric.events",
            "SELECT ';'; SELECT 2",
            "SELECT 1; -- comment\nSELECT 2",
            "SELECT 1; /* one */ SELECT 2",
        ] {
            assert!(!single_statement(sql), "{sql}");
        }
    }

    #[test]
    fn profile_limits_become_problems_without_quoting_the_body() {
        // The code is only the prefix. A later echo of the statement, or of
        // another code, must not change the class.
        let cases = [
            (
                "Code: 159. DB::Exception: Timeout exceeded: SELECT sleep(130)",
                "timeout",
                422,
            ),
            (
                "Code: 160. DB::Exception: The maximum sleep time is 3000000 microseconds",
                "timeout",
                422,
            ),
            (
                "Code: 158. DB::Exception: Limit for rows to read exceeded",
                "too_many_rows",
                422,
            ),
            (
                "Code: 396. DB::Exception: Limit for result exceeded",
                "too_many_rows",
                422,
            ),
            (
                "Code: 241. DB::Exception: Memory limit exceeded",
                "memory_limit",
                422,
            ),
            (
                "Code: 201. DB::Exception: Quota for user exceeded",
                "quota",
                429,
            ),
            (
                "Code: 164. DB::Exception: Cannot modify 'readonly'",
                "readonly",
                400,
            ),
            (
                "Code: 497. DB::Exception: Not enough privileges. INSERT",
                "readonly",
                400,
            ),
        ];
        for (body, code, status) in cases {
            let class = classify(body);
            assert_eq!(class.code, code, "{body}");
            assert_eq!(class.status.as_u16(), status, "{body}");
            assert!(!class.detail.contains("SELECT"), "{body}");
            assert!(!class.detail.contains("sleep"), "{body}");
        }
        let echoed =
            classify("Code: 62. DB::Exception: Syntax error: Code: 159 inside 'SELECT sleep(130)'");
        assert_eq!(echoed.code, "query_failed");
    }
}

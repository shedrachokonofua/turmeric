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
//! Property-level restrictions and mandatory row views are not applied here.
//! There is no restricted-reader contract to consume yet, and rewriting the
//! statement to hide columns would not cover raw JSON, derived tables or
//! materialized views. Until that contract lands, this route keeps the
//! general project reader and does not pretend the result is column-masked.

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
use turmeric_control::{Principal, Role, Scope};
use uuid::Uuid;

use crate::{AppState, Problem, problem_document};

/// Statements longer than this are refused before they reach ClickHouse.
/// The profile still bounds execution of anything under the cap.
const MAX_STATEMENT_BYTES: usize = 256 * 1024;
/// Rows returned to the caller. The `turmeric_ro` profile's
/// `max_result_rows` remains the hard ceiling; this only bounds the JSON body.
const MAX_RESPONSE_ROWS: usize = 10_000;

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
    let statement = statement(&body)?;
    let reader = state.project_reader(&project.ch_project_id)?;
    let started = Instant::now();
    match run(&reader, &statement).await {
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
    }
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
/// comment, or a dollar-quoted body is not a separator. This is not a
/// read-only check.
fn single_statement(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut index = 0;
    let mut quote: Option<u8> = None;
    let mut dollar: Option<&str> = None;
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
        if let Some(tag) = dollar {
            if sql[index..].starts_with(tag) {
                index += tag.len();
                dollar = None;
                continue;
            }
            index += 1;
            continue;
        }
        if let Some(mark) = quote {
            if byte == b'\\' && mark != b']' {
                index += 2;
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
            b'[' => {
                quote = Some(b']');
                index += 1;
            }
            b'$' => {
                let rest = &sql[index..];
                let end = rest[1..].find('$').map(|offset| offset + 1).filter(|end| {
                    rest[1..*end]
                        .bytes()
                        .all(|item| item.is_ascii_alphanumeric() || item == b'_')
                });
                match end {
                    Some(end) => {
                        dollar = Some(&rest[..=end]);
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
                let rest = sql[index + 1..].trim();
                if !rest.is_empty() {
                    return false;
                }
                index += 1;
            }
            _ => index += 1,
        }
    }
    true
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
    // `fetch_bytes` asks ClickHouse for JSONEachRow without appending the
    // format to the statement, and without requiring a typed row. An arbitrary
    // SELECT has no row type this crate can name. The statement is not rewritten.
    let mut cursor = reader
        .query(statement)
        .fetch_bytes("JSONEachRow")
        .map_err(clickhouse_failure)?;
    let mut raw = Vec::new();
    let mut rows_seen = 0usize;
    while rows_seen <= MAX_RESPONSE_ROWS {
        match cursor.next().await {
            Ok(Some(chunk)) => {
                rows_seen += chunk.iter().filter(|byte| **byte == b'\n').count();
                raw.extend_from_slice(&chunk);
            }
            Ok(None) => break,
            Err(error) => return Err(clickhouse_failure(error)),
        }
    }
    if rows_seen > MAX_RESPONSE_ROWS {
        return Err(SqlFailure::ClickHouse(
            "Code: 396. DB::Exception: Limit for result exceeded".to_owned(),
        ));
    }
    let mut names: Vec<String> = Vec::new();
    let mut rows = Vec::new();
    for line in raw.split(|byte| *byte == b'\n') {
        if line.is_empty() {
            continue;
        }
        let value: Value = serde_json::from_slice(line).map_err(|error| {
            tracing::error!(error = %error, "api: raw sql row is not JSON");
            SqlFailure::Problem(Problem::internal())
        })?;
        let Value::Object(object) = value else {
            tracing::error!("api: raw sql row is not a JSON object");
            return Err(SqlFailure::Problem(Problem::internal()));
        };
        // JSONEachRow names every selected column on each row, including nulls.
        // The first row fixes the order.
        if names.is_empty() {
            names.extend(object.keys().cloned());
        }
        rows.push(Value::Object(object));
    }
    let columns: Vec<Value> = names
        .into_iter()
        .map(|name| json!({"name": name}))
        .collect();
    Ok(json!({ "columns": columns, "rows": rows }))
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

//! Authorized `GET /api/v1/projects/{uuid}/usage` against real ClickHouse.
//!
//! Without `TURMERIC_CLICKHOUSE_URL` and `TURMERIC_DATABASE_URL` the test
//! prints a skip notice and returns. `TURMERIC_REQUIRE_SERVICES=1` makes a
//! missing service a failure.

#[path = "support.rs"]
mod support;

use std::collections::BTreeMap;

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use chrono::{NaiveDate, Utc};
use serde_json::{Map, Value, json};
use tower::ServiceExt as _;
use turmeric_api::router;
use turmeric_control::{Actor, AuditFilter, NewApiToken, ProjectSettings, Role, Scope};
use turmeric_protocol::ingested::{
    IngestedAttribution, IngestedBatch, IngestedBody, IngestedErrorRecord, IngestedErrors,
    IngestedEvent, IngestedNetwork, IngestedNetworkRecord, IngestedTiming, IngestedVitalRecord,
    IngestedVitals,
};
use turmeric_protocol::replay_index::{IngestedReplayIndex, ReplayChunk};
use uuid::Uuid;

fn required(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(url) => Some(url),
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("{name} must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => {
            eprintln!("skipping: {name} not set");
            None
        }
    }
}

async fn get(app: &axum::Router, token: &str, uri: &str) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(uri)
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("router responds");
    let status = response.status();
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    if status.is_client_error() {
        assert_eq!(content_type, "application/problem+json");
    }
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).expect("json body")
    };
    (status, body)
}

fn stamp(day: NaiveDate, hour: u32) -> chrono::DateTime<Utc> {
    day.and_hms_opt(hour, 0, 0).unwrap().and_utc()
}

fn events(project: &str, id: Uuid, day: NaiveDate, session: &str) -> IngestedBatch {
    let ts = stamp(day, 12);
    IngestedBatch {
        batch_id: format!("batch-{id}"),
        project_id: project.into(),
        received_at: ts,
        sent_at: ts,
        skew_ms: 0,
        attempt: 1,
        token_session_id: session.into(),
        token_user: None,
        events: vec![IngestedEvent {
            uuid: id,
            event: "click".into(),
            distinct_id: "anon".into(),
            session_id: session.into(),
            client_ts: ts,
            ts,
            properties: Map::new(),
            groups: BTreeMap::new(),
            release: String::new(),
            trace_id: String::new(),
            span_id: String::new(),
        }],
    }
}

fn network(project: &str, day: NaiveDate, body: &str) -> IngestedNetwork {
    let ts = stamp(day, 13);
    IngestedNetwork {
        batch_id: format!("net-{project}"),
        project_id: project.into(),
        received_at: ts,
        sent_at: ts,
        skew_ms: 0,
        attempt: 1,
        token_session_id: "net".into(),
        token_user: None,
        records: vec![IngestedNetworkRecord {
            interaction_id: String::new(),
            uuid: Uuid::new_v4(),
            distinct_id: "anon".into(),
            session_id: "net".into(),
            client_ts: ts,
            ts,
            method: "POST".into(),
            url: "https://app.test/orders".into(),
            status: Some(201),
            initiator: "fetch".into(),
            start: 0.0,
            duration: 1.0,
            timing: IngestedTiming {
                dns: None,
                connect: None,
                tls: None,
                request: None,
                response: None,
            },
            request_headers: BTreeMap::new(),
            response_headers: BTreeMap::new(),
            request_body: Some(IngestedBody {
                body: Some(body.into()),
                truncated: false,
                original_size: body.len() as u64,
            }),
            response_body: None,
            trace_id: String::new(),
            span_id: String::new(),
            error: None,
        }],
    }
}

fn errors(project: &str, day: NaiveDate) -> IngestedErrors {
    let ts = stamp(day, 14);
    let record = |kind: &str, count: u32| IngestedErrorRecord {
        interaction_id: String::new(),
        uuid: Uuid::new_v4(),
        distinct_id: "anon".into(),
        session_id: "err".into(),
        client_ts: ts,
        ts,
        kind: kind.into(),
        level: Some("error".into()),
        count,
        message: kind.into(),
        type_name: "Error".into(),
        stack: vec![],
        args: vec![],
        url: "https://app.test/app.js".into(),
        release: "1".into(),
    };
    IngestedErrors {
        batch_id: format!("err-{project}"),
        project_id: project.into(),
        received_at: ts,
        sent_at: ts,
        skew_ms: 0,
        attempt: 1,
        token_session_id: "err".into(),
        token_user: None,
        records: vec![record("exception", 2), record("console", 3)],
    }
}

fn vitals(project: &str, day: NaiveDate) -> IngestedVitals {
    let ts = stamp(day, 15);
    IngestedVitals {
        batch_id: format!("vital-{project}"),
        project_id: project.into(),
        received_at: ts,
        sent_at: ts,
        skew_ms: 0,
        attempt: 1,
        token_session_id: "vit".into(),
        token_user: None,
        records: vec![IngestedVitalRecord {
            uuid: Uuid::new_v4(),
            distinct_id: "anon".into(),
            session_id: "vit".into(),
            client_ts: ts,
            ts,
            name: "lcp".into(),
            value: 1.0,
            rating: Some("good".into()),
            navigation_type: Some("navigate".into()),
            attribution: IngestedAttribution {
                input_delay: None,
                processing_duration: None,
                presentation_delay: None,
                interaction_target: None,
                time_to_first_byte: None,
                resource_load_delay: None,
                resource_load_duration: None,
                element_render_delay: None,
                element: None,
                resource_url: None,
                largest_shift_target: None,
                largest_shift_value: None,
                load_state: None,
                dns_duration: None,
                connection_duration: None,
                request_duration: None,
                waiting_duration: None,
                cache_duration: None,
            },
            loaf_scripts: vec![],
            profile: None,
            url: String::new(),
            release: String::new(),
        }],
    }
}

fn replay(project: &str, day: NaiveDate, bytes_stored: u64) -> IngestedReplayIndex {
    let ts = stamp(day, 16);
    IngestedReplayIndex {
        project_id: project.into(),
        records: vec![ReplayChunk {
            session_id: "replay".into(),
            distinct_id: String::new(),
            seq: 0,
            object_key: format!("replay/{project}/chunk"),
            first_ts: ts,
            last_ts: ts,
            bytes: 1,
            bytes_stored,
            raw_bytes: 1,
            asset_refs: vec![],
            key_ref: "keys/replay".into(),
            received_at: ts,
        }],
    }
}

fn day_of(body: &Value, day: &str) -> Value {
    body["days"]
        .as_array()
        .expect("days")
        .iter()
        .find(|row| row["day"] == day)
        .cloned()
        .unwrap_or_else(|| panic!("missing {day} in {body}"))
}

#[tokio::test]
async fn usage_is_exact_isolated_and_quota_patch_is_audited() {
    let (Some(clickhouse_url), Some(_)) = (
        required("TURMERIC_CLICKHOUSE_URL"),
        required("TURMERIC_DATABASE_URL"),
    ) else {
        return;
    };
    let project = format!("usage-{}", Uuid::new_v4().simple());
    let other = format!("usage-other-{}", Uuid::new_v4().simple());
    let client = turmeric_store::client(&clickhouse_url, "default", "");
    let control = support::control().await.expect("database configured");
    turmeric_store::migrate(&client, &control)
        .await
        .expect("schema");
    let (mut state, owner, project_id) =
        support::project_state(&project, client.clone(), None, None)
            .await
            .expect("database");
    let control = state.control.clone();
    let details = control.read_project(project_id).await.expect("project");
    // The usage route reads through the project's ClickHouse reader, so this
    // test provisions one the way the bootstrap CLI does.
    let credentials = turmeric_chaccess::ensure_project(&client, &details.project)
        .await
        .expect("reader user");
    let manifest = turmeric_chaccess::ReaderManifest::parse(
        json!({
            "version": 2,
            "projects": {project.clone(): {"password": credentials.password}},
            "restricted": {},
        })
        .to_string()
        .as_bytes(),
    )
    .expect("manifest");
    state.readers = Some(turmeric_chaccess::ReaderFactory::new(
        clickhouse_url.clone(),
        manifest,
    ));
    let foreign = control
        .create_project(
            turmeric_control::NewProject {
                org_id: details.project.org_id,
                slug: "other".into(),
                name: "Other".into(),
                ch_project_id: other.clone(),
                origins: vec!["https://other.test".into()],
                settings: ProjectSettings::default(),
            },
            &Actor::Platform,
        )
        .await
        .expect("other project");
    let _ = owner;
    let today = Utc::now().date_naive();
    let yesterday = today.pred_opt().unwrap();
    let tomorrow = today.succ_opt().unwrap();
    let event_id = Uuid::new_v4();
    let late_id = Uuid::new_v4();
    turmeric_store::insert_batch(
        &client,
        &events(&project, event_id, today, "shared"),
        &format!("token-{event_id}"),
        365,
    )
    .await
    .expect("today event");
    // Same session, earlier day: the session moves to yesterday and the event
    // counter stays on today.
    turmeric_store::insert_batch(
        &client,
        &events(&project, late_id, yesterday, "shared"),
        &format!("token-{late_id}"),
        365,
    )
    .await
    .expect("yesterday event");
    turmeric_store::insert_batch(
        &client,
        &events(&other, Uuid::new_v4(), today, "foreign"),
        &format!("token-{}", Uuid::new_v4()),
        365,
    )
    .await
    .expect("foreign event");
    turmeric_store::capture::insert_network(
        &client,
        &network(&project, today, "abcd"),
        &format!("net-{}", Uuid::new_v4()),
        365,
    )
    .await
    .expect("network");
    let mut symbolicator = turmeric_symbolicate::Symbolicator::new(
        turmeric_symbolicate::DEFAULT_CACHE_BYTES,
        turmeric_telemetry::Metrics::in_memory(),
    );
    let mut artifacts = turmeric_store::symbolicate::StoredMaps::new(None);
    turmeric_store::capture::insert_errors(
        &client,
        &errors(&project, today),
        &format!("err-{}", Uuid::new_v4()),
        365,
        &mut symbolicator,
        &mut artifacts,
    )
    .await
    .expect("errors");
    turmeric_store::capture::insert_vitals(
        &client,
        &vitals(&project, today),
        &format!("vital-{}", Uuid::new_v4()),
        365,
    )
    .await
    .expect("vitals");
    turmeric_store::capture::insert_replay(
        &client,
        &replay(&project, today, 40),
        &format!("replay-{}", Uuid::new_v4()),
        365,
    )
    .await
    .expect("replay");

    let metering = control
        .create_api_token(
            NewApiToken {
                org: details.project.org_id,
                actor: Actor::Platform,
                scopes: vec![Scope::MeteringRead],
                project: Some(project_id),
                min_role: Role::Viewer,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .expect("metering token")
        .plaintext;
    let events_only = control
        .create_api_token(
            NewApiToken {
                org: details.project.org_id,
                actor: Actor::Platform,
                scopes: vec![Scope::EventsRead],
                project: Some(project_id),
                min_role: Role::Viewer,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .expect("events token")
        .plaintext;
    let app = router(state);
    let path = format!("/api/v1/projects/{project_id}/usage?from={yesterday}&to={tomorrow}");
    let (status, body) = get(&app, &metering, &path).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["from"], yesterday.to_string());
    assert_eq!(body["to"], tomorrow.to_string());
    assert_eq!(body["days"].as_array().unwrap().len(), 2, "{body}");
    let yesterday_row = day_of(&body, &yesterday.to_string());
    assert_eq!(yesterday_row["events"], 1, "{yesterday_row}");
    assert_eq!(yesterday_row["sessions"], 1, "{yesterday_row}");
    let today_row = day_of(&body, &today.to_string());
    assert_eq!(today_row["events"], 1, "{today_row}");
    assert_eq!(today_row["sessions"], 4, "{today_row}");
    assert_eq!(today_row["network_records"], 1, "{today_row}");
    assert_eq!(today_row["network_body_bytes"], 4, "{today_row}");
    assert_eq!(today_row["errors"], 2, "{today_row}");
    assert_eq!(today_row["console_records"], 3, "{today_row}");
    assert_eq!(today_row["vitals"], 1, "{today_row}");
    assert_eq!(today_row["replay_bytes_stored"], 40, "{today_row}");

    // Sums survive a merge. The session stays on its earliest day.
    client
        .query("OPTIMIZE TABLE turmeric.usage_daily FINAL")
        .execute()
        .await
        .expect("optimize");
    let (status, merged) = get(&app, &metering, &path).await;
    assert_eq!(status, StatusCode::OK, "{merged}");
    assert_eq!(merged["days"], body["days"], "{merged}");

    let one_day = format!("/api/v1/projects/{project_id}/usage?from={today}&to={tomorrow}");
    let (status, bounded) = get(&app, &metering, &one_day).await;
    assert_eq!(status, StatusCode::OK, "{bounded}");
    assert_eq!(bounded["days"].as_array().unwrap().len(), 1, "{bounded}");
    assert_eq!(bounded["days"][0]["day"], today.to_string());

    let foreign_path = format!(
        "/api/v1/projects/{}/usage?from={yesterday}&to={tomorrow}",
        foreign.project.id
    );
    let (status, denied) = get(&app, &metering, &foreign_path).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{denied}");
    let (status, scope) = get(&app, &events_only, &path).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{scope}");
    let (status, missing) = get(&app, "not-a-token", &path).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{missing}");

    for bad in [
        format!("/api/v1/projects/{project_id}/usage"),
        format!("/api/v1/projects/{project_id}/usage?from={today}&to={today}"),
        format!("/api/v1/projects/{project_id}/usage?from={tomorrow}&to={today}"),
        format!("/api/v1/projects/{project_id}/usage?from={today}T00:00:00Z&to={tomorrow}"),
        format!("/api/v1/projects/{project_id}/usage?from=not-a-date&to={tomorrow}"),
        format!("/api/v1/projects/{project_id}/usage?from={today}&to={tomorrow}&extra=1"),
    ] {
        let (status, problem) = get(&app, &metering, &bad).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}: {problem}");
    }

    let writer = control
        .create_api_token(
            NewApiToken {
                org: details.project.org_id,
                actor: Actor::Platform,
                scopes: vec![Scope::ProjectsWrite, Scope::ProjectsRead],
                project: Some(project_id),
                min_role: Role::Admin,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .expect("writer")
        .plaintext;
    let settings = json!({
        "retention_days": 30,
        "network_retention_days": 30,
        "token_ttl_secs": 3600,
        "edge_config_max_age_secs": 60,
        "consent_mode": "opt_in",
        "remote_config": details.settings.remote_config,
        "max_events_per_day": 10,
        "max_replay_bytes_per_day": 20,
        "max_network_body_bytes_per_day": 30,
        "max_console_records_per_day": 40
    });
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PATCH")
                .uri(format!("/api/v1/projects/{project_id}"))
                .header(header::AUTHORIZATION, format!("Bearer {writer}"))
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::IF_MATCH, "*")
                .body(Body::from(json!({"settings": settings}).to_string()))
                .expect("patch"),
        )
        .await
        .expect("patch response");
    assert_eq!(response.status(), StatusCode::OK);
    let stored = control.settings(project_id).await.expect("settings");
    assert_eq!(stored.max_events_per_day, Some(10));
    assert_eq!(stored.max_replay_bytes_per_day, Some(20));
    assert_eq!(stored.max_network_body_bytes_per_day, Some(30));
    assert_eq!(stored.max_console_records_per_day, Some(40));
    let rows = control
        .list_audit(&AuditFilter {
            project: Some(project_id),
            ..AuditFilter::default()
        })
        .await
        .expect("audit");
    assert!(
        rows.iter().any(|row| row.action == "project.update"),
        "quota patch must be audited: {rows:?}"
    );
    // Metering cannot change quotas, and there is no parallel quota route.
    let (status, forbidden) = get(&app, &metering, &format!("/api/v1/projects/{project_id}")).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{forbidden}");
    let _ = owner;
}

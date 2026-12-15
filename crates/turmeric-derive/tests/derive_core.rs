use std::collections::BTreeMap;

use chrono::{Duration, TimeZone, Utc};
use serde_json::json;
use turmeric_derive::{
    DebugError, DebugEvent, DebugNetwork, DebugSessionSummary, DebugTraceSpan, DebugVital,
    ReproBundle, SessionBundleInput, analyze_root_cause, build_dossier, build_repro_bundle,
};
use uuid::Uuid;

fn sample_bundle() -> SessionBundleInput {
    let start = Utc.with_ymd_and_hms(2026, 12, 1, 10, 0, 0).unwrap();
    let click_ts = start + Duration::seconds(5);
    let net_ts = start + Duration::seconds(6);
    let span_ts = start + Duration::seconds(6);
    let err_ts = start + Duration::seconds(7);
    let end = start + Duration::seconds(15);
    let trace_id = "4bf92f3577b34da6a3ce929d0e0e4736".to_owned();

    SessionBundleInput {
        project_id: Uuid::nil(),
        project_slug: "orion".into(),
        summary: DebugSessionSummary {
            session_id: "sess-1".into(),
            distinct_id: "user-1".into(),
            start,
            end,
            duration_ms: 15_000,
            event_count: 3,
            pageview_count: 1,
            autocapture_count: 1,
            error_count: 1,
            console_error_count: 0,
            network_count: 1,
            network_error_count: 1,
            frustration_score: 45,
            notability: 75,
            rageclick_count: 1,
            dead_click_count: 0,
            slow_click_count: 0,
            error_click_count: 1,
            api_error_click_count: 1,
            worst_lcp: 2800.0,
            worst_inp: 220.0,
            worst_cls: 0.05,
            replay_chunks: 2,
            replay_bytes: 12000,
            entry_url: "https://home.shdr.ch/".into(),
            exit_url: "https://home.shdr.ch/settings".into(),
            in_progress: false,
        },
        events: vec![
            DebugEvent {
                uuid: Uuid::from_u128(1),
                event: "$pageview".into(),
                distinct_id: "user-1".into(),
                session_id: "sess-1".into(),
                ts: start,
                properties: json!({
                    "$current_url": "https://home.shdr.ch/settings",
                    "$pathname": "/settings",
                    "$browser": "Chrome",
                    "$os": "macOS",
                }),
                release: "1.4.2".into(),
                trace_id: String::new(),
                span_id: String::new(),
            },
            DebugEvent {
                uuid: Uuid::from_u128(2),
                event: "$rageclick".into(),
                distinct_id: "user-1".into(),
                session_id: "sess-1".into(),
                ts: click_ts,
                properties: json!({
                    "$current_url": "https://home.shdr.ch/settings",
                    "$selector": "button#save-profile",
                    "$el_text": "Save Profile",
                }),
                release: "1.4.2".into(),
                trace_id: trace_id.clone(),
                span_id: "00f067aa0ba902b7".into(),
            },
        ],
        network: vec![DebugNetwork {
            interaction_id: String::new(),
            uuid: Uuid::from_u128(3),
            ts: net_ts,
            method: "POST".into(),
            url: "https://home.shdr.ch/api/profile".into(),
            host: "home.shdr.ch".into(),
            path: "/api/profile".into(),
            status: Some(500),
            initiator: "fetch".into(),
            duration_ms: 412.5,
            request_headers: BTreeMap::from([("content-type".into(), "application/json".into())]),
            response_headers: BTreeMap::new(),
            request_body: r#"{"name":"Shedrach"}"#.into(),
            response_body: r#"{"error":"db timeout"}"#.into(),
            trace_id: trace_id.clone(),
            span_id: "00f067aa0ba902b7".into(),
            error: String::new(),
        }],
        errors: vec![DebugError {
            interaction_id: String::new(),
            uuid: Uuid::from_u128(4),
            ts: err_ts,
            kind: "exception".into(),
            level: "error".into(),
            error_type: "TypeError".into(),
            message: "Cannot read properties of undefined (reading 'ok')".into(),
            raw_stack: "at save (app.js:1:42)".into(),
            symbolicated_stack: "at saveProfile (src/routes/settings/+page.svelte:88:12)".into(),
            fingerprint: "fp-save-profile".into(),
            args: String::new(),
            release: "1.4.2".into(),
            url: "https://home.shdr.ch/settings".into(),
            trace_id: trace_id.clone(),
        }],
        vitals: vec![DebugVital {
            uuid: Uuid::from_u128(5),
            ts: start + Duration::seconds(2),
            name: "lcp".into(),
            value: 2800.0,
            rating: "needs-improvement".into(),
            navigation_type: "navigate".into(),
            attribution: String::new(),
            loaf_scripts: String::new(),
            url: "https://home.shdr.ch/settings".into(),
            release: "1.4.2".into(),
        }],
        traces: vec![DebugTraceSpan {
            timestamp: span_ts,
            trace_id,
            span_id: "11f067aa0ba902b7".into(),
            parent_span_id: "00f067aa0ba902b7".into(),
            service_name: "orion-api".into(),
            span_name: "POST /api/profile".into(),
            span_kind: "SPAN_KIND_SERVER".into(),
            duration_ms: 405.0,
            status_code: "STATUS_CODE_ERROR".into(),
            status_message: "postgres connection timeout".into(),
            attributes: BTreeMap::from([("db.system".into(), "postgresql".into())]),
        }],
    }
}

#[test]
fn dossier_includes_timeline_key_moments_and_markdown() {
    let bundle = sample_bundle();
    let dossier = build_dossier(&bundle);
    assert_eq!(dossier.session_id, "sess-1");
    assert!(!dossier.entries.is_empty());
    assert!(!dossier.key_moments.is_empty());
    assert!(dossier.markdown.contains("Save Profile"));
    assert!(dossier.markdown.contains("POST"));
    assert!(dossier.markdown.contains("orion-api"));
}

#[test]
fn repro_bundle_produces_valid_har_and_schema() {
    let bundle = sample_bundle();
    let now = Utc.with_ymd_and_hms(2026, 12, 1, 11, 0, 0).unwrap();
    let repro = build_repro_bundle(&bundle, now);
    assert_eq!(repro.har["log"]["version"], "1.2");
    assert_eq!(repro.har["log"]["entries"].as_array().unwrap().len(), 1);
    assert_eq!(repro.errors.len(), 1);
    assert_eq!(repro.backend_traces.len(), 1);
    assert!(!repro.actions.is_empty());
    let schema = schemars::schema_for!(ReproBundle);
    let schema_json = serde_json::to_string_pretty(&schema).unwrap();
    let schema_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../spec/repro-bundle.schema.json");
    if std::env::var_os("UPDATE_SPEC").is_some() {
        std::fs::write(&schema_path, format!("{schema_json}\n")).unwrap();
    }
    let stored: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&schema_path).unwrap()).unwrap();
    assert_eq!(stored, serde_json::to_value(schema).unwrap());
}

#[test]
fn root_cause_correlates_click_to_network_and_otel_span() {
    let bundle = sample_bundle();
    let report = analyze_root_cause(&bundle);
    assert!(!report.findings.is_empty());
    let top = &report.findings[0];
    assert!(
        top.chain.len() >= 2,
        "expected multi-hop causal chain: {:?}",
        top.chain
    );
    assert!(
        top.summary.contains("Save Profile")
            && (top
                .chain
                .iter()
                .any(|c| c.description.contains("orion-api"))
                || top
                    .chain
                    .iter()
                    .any(|c| c.description.contains("/api/profile"))),
        "unexpected finding: {:?}",
        top
    );
}

#[test]
fn sdk_request_beats_concurrent_background_failure() {
    let mut b = sample_bundle();
    b.events[1].properties["$network_uuid"] = json!(b.network[0].uuid);
    let mut unrelated = b.network[0].clone();
    unrelated.path = "/background".into();
    unrelated.uuid = Uuid::from_u128(99);
    unrelated.ts = b.events[1].ts;
    unrelated.trace_id.clear();
    b.network.insert(0, unrelated);
    let f = &analyze_root_cause(&b).findings[0];
    assert!(f.chain[1].description.contains("/api/profile"));
    assert_eq!(json!(f.provenance), "directly_linked");
    assert_eq!(f.category, "backend_failure");
}
#[test]
fn slow_success_and_missing_trace() {
    let mut b = sample_bundle();
    b.network[0].status = Some(200);
    b.network[0].duration_ms = 2300.;
    b.network[0].error.clear();
    b.traces[0].status_code = "STATUS_CODE_OK".into();
    assert_eq!(analyze_root_cause(&b).findings[0].category, "slow_api");
    b.network[0].status = Some(503);
    assert_eq!(analyze_root_cause(&b).findings[0].category, "api_failure");
    b.traces.clear();
    assert_eq!(analyze_root_cause(&b).findings[0].category, "api_failure");
}
#[test]
fn missing_replay_and_healthy_session() {
    let mut b = sample_bundle();
    b.summary.replay_chunks = 0;
    b.traces.clear();
    b.errors.clear();
    b.network.clear();
    b.events.truncate(1);
    assert!(analyze_root_cause(&b).findings.is_empty());
    assert_eq!(
        turmeric_derive::evidence::EvidenceBundle::session(&b).coverage["replay_chunks"],
        0
    );
}
#[test]
fn insufficient_exposure_and_equal_rates() {
    use turmeric_derive::compare::{WindowMetrics, compare_windows};
    let window = |n| WindowMetrics {
        sessions: n,
        total_errors: n / 10,
        error_fingerprints: BTreeMap::from([("fp".into(), (n / 10, String::new()))]),
        ..Default::default()
    };
    assert_eq!(window(0).crash_free_rate(), None);
    assert!(compare_windows(window(20), window(100)).insufficient_data);
    assert!(!compare_windows(window(100), window(200)).regressed);
}

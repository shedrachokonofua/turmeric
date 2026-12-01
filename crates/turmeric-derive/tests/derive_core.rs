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
    if !schema_path.exists() {
        std::fs::write(&schema_path, format!("{schema_json}\n")).unwrap();
    }
    let stored: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&schema_path).unwrap()).unwrap();
    assert!(stored.is_object());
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

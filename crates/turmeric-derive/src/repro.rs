//! Reproducible bug bundle builder (spec §13).
//!
//! Exports a self-contained JSON document combining user actions, a HAR 1.2
//! archive of captured network requests, symbolicated errors/console logs,
//! Web Vitals, correlated backend OTel traces, and step-by-step repro notes.

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::root_cause::{RootCauseReport, analyze_root_cause};
use crate::types::{
    DebugError, DebugNetwork, DebugSessionSummary, DebugTraceSpan, DebugVital, SessionBundleInput,
};

/// One reconstructed user interaction or navigation step.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ReproAction {
    pub step: usize,
    pub offset_ms: i64,
    pub ts: DateTime<Utc>,
    pub event: String,
    pub url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub element_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub element_selector: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
}

/// Minimal HAR 1.2 entry constructed from `turmeric.network`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct HarEntry {
    #[serde(rename = "startedDateTime")]
    pub started_date_time: DateTime<Utc>,
    pub time: f64,
    pub request: Value,
    pub response: Value,
    pub timings: Value,
    #[serde(rename = "_turmeric_trace_id", skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    #[serde(rename = "_turmeric_error", skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Minimal HAR 1.2 top-level log.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct HarLog {
    pub version: String,
    pub creator: Value,
    pub entries: Vec<HarEntry>,
}

/// Complete reproducible bug bundle (`spec/repro-bundle.schema.json`).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ReproBundle {
    pub schema_version: u32,
    pub exported_at: DateTime<Utc>,
    pub project_id: Uuid,
    pub project_slug: String,
    pub session: DebugSessionSummary,
    pub environment: Value,
    pub replay_stream_path: String,
    pub actions: Vec<ReproAction>,
    pub har: Value,
    pub errors: Vec<DebugError>,
    pub vitals: Vec<DebugVital>,
    pub backend_traces: Vec<DebugTraceSpan>,
    pub root_cause: RootCauseReport,
    pub repro_steps: Vec<String>,
}

/// Build a reproducible bug bundle from one session's captured telemetry.
pub fn build_repro_bundle(input: &SessionBundleInput, now: DateTime<Utc>) -> ReproBundle {
    let start = input.summary.start;
    let mut actions = Vec::new();
    let mut environment = serde_json::Map::new();

    for ev in &input.events {
        // Capture first-seen environment fields from event properties.
        for key in [
            "$browser",
            "$browser_version",
            "$os",
            "$os_version",
            "$device_type",
            "$viewport_width",
            "$viewport_height",
            "$screen_width",
            "$screen_height",
            "$lib_version",
        ] {
            if !environment.contains_key(key)
                && let Some(val) = ev.properties.get(key)
                && !val.is_null()
            {
                environment.insert(key.to_string(), val.clone());
            }
        }
        if !environment.contains_key("release") && !ev.release.is_empty() {
            environment.insert("release".into(), json!(ev.release));
        }

        let url = ev
            .properties
            .get("$current_url")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let element_name = ev
            .properties
            .get("$el_name")
            .or_else(|| ev.properties.get("$el_text"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let element_selector = extract_selector(&ev.properties);
        actions.push(ReproAction {
            step: actions.len() + 1,
            offset_ms: (ev.ts - start).num_milliseconds(),
            ts: ev.ts,
            event: ev.event.clone(),
            url,
            element_name,
            element_selector,
            trace_id: if ev.trace_id.is_empty() {
                None
            } else {
                Some(ev.trace_id.clone())
            },
        });
    }

    let har_entries: Vec<HarEntry> = input.network.iter().map(to_har_entry).collect();
    let har = json!({
        "log": HarLog {
            version: "1.2".into(),
            creator: json!({ "name": "turmeric", "version": "0.1.0" }),
            entries: har_entries,
        }
    });

    let root_cause = analyze_root_cause(input);

    let mut repro_steps = Vec::new();
    if !input.summary.entry_url.is_empty() {
        repro_steps.push(format!("Open {}", input.summary.entry_url));
    }
    for action in actions.iter().take(40) {
        if action.event == "$pageview" && !action.url.is_empty() {
            repro_steps.push(format!("Navigate to {}", action.url));
        } else if let Some(name) = &action.element_name {
            let sel = action
                .element_selector
                .as_deref()
                .map(|s| format!(" ({s})"))
                .unwrap_or_default();
            repro_steps.push(format!("{} \"{name}\"{sel}", action.event));
        } else if action.event.starts_with('$') {
            repro_steps.push(format!("Trigger {} on {}", action.event, action.url));
        }
    }
    for finding in root_cause.findings.iter().take(5) {
        repro_steps.push(format!("Observe failure: {}", finding.summary));
    }

    ReproBundle {
        schema_version: 1,
        exported_at: now,
        project_id: input.project_id,
        project_slug: input.project_slug.clone(),
        session: input.summary.clone(),
        environment: Value::Object(environment),
        replay_stream_path: format!(
            "/api/v1/projects/{}/sessions/{}/replay",
            input.project_id, input.summary.session_id
        ),
        actions,
        har,
        errors: input.errors.clone(),
        vitals: input.vitals.clone(),
        backend_traces: input.traces.clone(),
        root_cause,
        repro_steps,
    }
}

fn to_har_entry(net: &DebugNetwork) -> HarEntry {
    let req_headers: Vec<Value> = net
        .request_headers
        .iter()
        .map(|(k, v)| json!({ "name": k, "value": v }))
        .collect();
    let resp_headers: Vec<Value> = net
        .response_headers
        .iter()
        .map(|(k, v)| json!({ "name": k, "value": v }))
        .collect();
    let post_data = if net.request_body.is_empty() {
        Value::Null
    } else {
        json!({ "mimeType": "application/json", "text": net.request_body })
    };
    let status = net.status.unwrap_or(0);
    HarEntry {
        started_date_time: net.ts,
        time: net.duration_ms,
        request: json!({
            "method": net.method,
            "url": net.url,
            "httpVersion": "HTTP/1.1",
            "headers": req_headers,
            "queryString": [],
            "headersSize": -1,
            "bodySize": net.request_body.len(),
            "postData": post_data,
        }),
        response: json!({
            "status": status,
            "statusText": "",
            "httpVersion": "HTTP/1.1",
            "headers": resp_headers,
            "content": {
                "size": net.response_body.len(),
                "mimeType": net.response_headers.get("content-type").cloned().unwrap_or_default(),
                "text": net.response_body,
            },
            "redirectURL": "",
            "headersSize": -1,
            "bodySize": net.response_body.len(),
        }),
        timings: json!({ "send": 0, "wait": net.duration_ms, "receive": 0 }),
        trace_id: if net.trace_id.is_empty() {
            None
        } else {
            Some(net.trace_id.clone())
        },
        error: if net.error.is_empty() {
            None
        } else {
            Some(net.error.clone())
        },
    }
}

fn extract_selector(props: &Value) -> Option<String> {
    let chain = props.get("$elements").and_then(Value::as_array)?;
    let first = chain.first()?;
    let tag = first.get("tag")?.as_str()?;
    if let Some(id) = first["id"].as_str().filter(|v| !v.is_empty()) {
        return Some(format!("{tag}#{id}"));
    }
    for key in ["data-testid", "data-test", "data-cy"] {
        if let Some(value) = first["attributes"][key].as_str() {
            return Some(format!("{tag}[{key}={value:?}]"));
        }
    }
    let mut out = tag.to_owned();
    if let Some(classes) = first["classes"].as_array() {
        for c in classes.iter().filter_map(Value::as_str).take(3) {
            out.push('.');
            out.push_str(c);
        }
    }
    Some(out)
}

//! Click-to-root-cause correlation (spec §13).
//!
//! Links frustrated or failing user actions → browser network requests or
//! frontend exceptions → backend `otel.otel_traces` slowest/failing spans.

use chrono::{DateTime, TimeDelta, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::types::{DebugTraceSpan, SessionBundleInput};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Provenance {
    Observed,
    DirectlyLinked,
    Correlated,
    Hypothesized,
}
const CORRELATION_WINDOW_SECS: i64 = 5;

/// One step in a causal chain from user action to root cause.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct CausalLink {
    pub layer: String,
    pub provenance: Provenance,
    pub ts: DateTime<Utc>,
    pub description: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fingerprint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<f64>,
}

/// One diagnosed root-cause finding within a session.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RootCauseFinding {
    pub category: String,
    pub provenance: Provenance,
    pub summary: String,
    pub chain: Vec<CausalLink>,
}

/// Full click-to-root-cause analysis for a session.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RootCauseReport {
    pub session_id: String,
    pub findings: Vec<RootCauseFinding>,
}

/// Correlate user frustration/clicks, network failures, frontend errors, and backend OTel traces.
pub fn analyze_root_cause(input: &SessionBundleInput) -> RootCauseReport {
    let mut findings = Vec::new();
    let window = TimeDelta::seconds(CORRELATION_WINDOW_SECS);

    // 1. Correlate frustrated clicks -> failed/slow network requests -> backend OTel spans + frontend errors.
    for ev in &input.events {
        let is_trigger = matches!(
            ev.event.as_str(),
            "$rageclick" | "$dead_click" | "$slow_click" | "$error_click" | "$api_error_click"
        );
        if !is_trigger {
            continue;
        }
        let el = ev
            .properties
            .get("$el_name")
            .or_else(|| ev.properties.get("$el_text"))
            .and_then(Value::as_str)
            .unwrap_or("element");
        let mut chain = vec![CausalLink {
            provenance: Provenance::Observed,
            layer: "ui".into(),
            ts: ev.ts,
            description: format!("{} on \"{}\"", ev.event, el),
            trace_id: non_empty(&ev.trace_id),
            fingerprint: None,
            duration_ms: None,
        }];

        // Find network errors/slow calls within [-1s, +5s] of the click.
        let prop = |key: &str| {
            ev.properties
                .get(key)
                .and_then(Value::as_str)
                .filter(|v| !v.is_empty())
        };
        let nid = prop("$network_uuid");
        let eid = prop("$error_uuid");
        let trace =
            prop("$trace_id").or_else(|| (!ev.trace_id.is_empty()).then_some(ev.trace_id.as_str()));
        let direct = Provenance::DirectlyLinked;
        let temporal = Provenance::Correlated;
        let interaction = prop("$interaction_id");
        let explicit = nid.is_some() || eid.is_some() || trace.is_some() || interaction.is_some();
        let matched_net = input
            .network
            .iter()
            .find(|n| nid.is_some_and(|id| n.uuid.to_string() == id))
            .or_else(|| {
                input
                    .network
                    .iter()
                    .find(|n| trace == Some(n.trace_id.as_str()))
            })
            .or_else(|| {
                input.network.iter().find(|n| {
                    interaction == Some(n.interaction_id.as_str())
                        && (n.status.is_some_and(|v| v >= 400)
                            || !n.error.is_empty()
                            || n.duration_ms >= 1500.)
                })
            })
            .or_else(|| {
                input
                    .network
                    .iter()
                    .filter(|n| {
                        let d = n.ts - ev.ts;
                        !explicit
                            && d >= TimeDelta::seconds(-1)
                            && d <= window
                            && (n.status.is_some_and(|s| s >= 400)
                                || !n.error.is_empty()
                                || n.duration_ms >= 1500.)
                    })
                    .min_by_key(|n| (n.ts - ev.ts).num_milliseconds().abs())
            });
        if let Some(net) = matched_net {
            let status = net
                .status
                .map(|s| s.to_string())
                .unwrap_or_else(|| "network_error".into());
            chain.push(CausalLink {
                layer: "network".into(),
                provenance: if explicit { direct } else { temporal },
                ts: net.ts,
                description: format!(
                    "{} {} -> {} ({:.0}ms)",
                    net.method, net.path, status, net.duration_ms
                ),
                trace_id: non_empty(&net.trace_id),
                fingerprint: None,
                duration_ms: Some(net.duration_ms),
            });
            if !net.trace_id.is_empty()
                && let Some(span) = worst_span_for_trace(&input.traces, &net.trace_id)
            {
                chain.push(CausalLink {
                    provenance: Provenance::DirectlyLinked,
                    layer: "backend_trace".into(),
                    ts: span.timestamp,
                    description: format!(
                        "{} {} ({:.1}ms, {}){}",
                        span.service_name,
                        span.span_name,
                        span.duration_ms,
                        span.status_code,
                        if span.status_message.is_empty() {
                            String::new()
                        } else {
                            format!(": {}", span.status_message)
                        }
                    ),
                    trace_id: Some(span.trace_id.clone()),
                    fingerprint: None,
                    duration_ms: Some(span.duration_ms),
                });
            }
        }

        // Find frontend errors within [0, +5s] of the click.
        let err = input
            .errors
            .iter()
            .find(|e| eid.is_some_and(|id| e.uuid.to_string() == id))
            .or_else(|| {
                input
                    .errors
                    .iter()
                    .find(|e| trace == Some(e.trace_id.as_str()))
            })
            .or_else(|| {
                input
                    .errors
                    .iter()
                    .find(|e| interaction == Some(e.interaction_id.as_str()))
            })
            .or_else(|| {
                input.errors.iter().find(|e| {
                    !explicit
                        && (e.kind != "console" || e.level == "error")
                        && e.ts >= ev.ts
                        && e.ts - ev.ts <= window
                })
            });
        if let Some(err) = err {
            chain.push(CausalLink {
                layer: "frontend_error".into(),
                provenance: if explicit { direct } else { temporal },
                ts: err.ts,
                description: format!("{}: {}", err.error_type, err.message),
                trace_id: non_empty(&err.trace_id),
                fingerprint: non_empty(&err.fingerprint),
                duration_ms: None,
            });
        }
        let (category, provenance, summary) = if let Some(net) = matched_net.filter(|n| {
            n.status.is_some_and(|s| s >= 400) || !n.error.is_empty() || n.duration_ms >= 1500.
        }) {
            let failed = net.status.is_some_and(|s| s >= 400) || !net.error.is_empty();
            let backend = input.traces.iter().any(|s| {
                !net.trace_id.is_empty()
                    && s.trace_id == net.trace_id
                    && matches!(
                        s.status_code.to_ascii_uppercase().as_str(),
                        "ERROR" | "STATUS_CODE_ERROR"
                    )
            });
            let category = if !failed {
                "slow_api"
            } else if backend {
                "backend_failure"
            } else {
                "api_failure"
            };
            let link = chain
                .iter()
                .find(|l| backend && failed && l.layer == "backend_trace")
                .unwrap_or(&chain[1]);
            (
                category,
                chain[1].provenance,
                format!("{} on {el} associated with {}", ev.event, link.description),
            )
        } else if let Some(e) = err {
            (
                "frontend_exception",
                if explicit { direct } else { temporal },
                format!("{} on {el} associated with {}", ev.event, e.message),
            )
        } else {
            (
                "ui_unresponsive",
                Provenance::Hypothesized,
                format!("{} on {el}, no linked failure observed", ev.event),
            )
        };
        findings.push(RootCauseFinding {
            category: category.into(),
            provenance,
            summary,
            chain,
        });
    }

    // 2. Uncorrelated frontend exceptions (not already attributed to a click).
    for err in &input.errors {
        if err.kind == "console" {
            continue;
        }
        let already_cited = findings.iter().any(|f| {
            f.chain
                .iter()
                .any(|l| l.fingerprint.as_deref() == Some(err.fingerprint.as_str()))
        });
        if already_cited {
            continue;
        }
        let mut chain = vec![CausalLink {
            provenance: Provenance::Observed,
            layer: "frontend_error".into(),
            ts: err.ts,
            description: format!(
                "{}: {}{}",
                err.error_type,
                err.message,
                first_frame(&err.symbolicated_stack, &err.raw_stack)
            ),
            trace_id: non_empty(&err.trace_id),
            fingerprint: non_empty(&err.fingerprint),
            duration_ms: None,
        }];
        if !err.trace_id.is_empty()
            && let Some(span) = worst_span_for_trace(&input.traces, &err.trace_id)
        {
            chain.push(CausalLink {
                provenance: Provenance::DirectlyLinked,
                layer: "backend_trace".into(),
                ts: span.timestamp,
                description: format!(
                    "{} {} ({:.1}ms, {})",
                    span.service_name, span.span_name, span.duration_ms, span.status_code
                ),
                trace_id: Some(span.trace_id.clone()),
                fingerprint: None,
                duration_ms: Some(span.duration_ms),
            });
        }
        findings.push(RootCauseFinding {
            category: "frontend_exception".into(),
            provenance: Provenance::Observed,
            summary: format!("Unhandled {} on {}", err.error_type, err.url),
            chain,
        });
    }

    RootCauseReport {
        session_id: input.summary.session_id.clone(),
        findings,
    }
}

fn worst_span_for_trace<'a>(
    traces: &'a [DebugTraceSpan],
    trace_id: &str,
) -> Option<&'a DebugTraceSpan> {
    let matching: Vec<&DebugTraceSpan> = traces.iter().filter(|s| s.trace_id == trace_id).collect();
    if matching.is_empty() {
        return None;
    }
    // Prefer an error span first, otherwise slowest span.
    if let Some(err_span) = matching
        .iter()
        .filter(|s| {
            s.status_code.eq_ignore_ascii_case("STATUS_CODE_ERROR")
                || s.status_code.eq_ignore_ascii_case("ERROR")
        })
        .max_by(|a, b| a.duration_ms.total_cmp(&b.duration_ms))
    {
        return Some(*err_span);
    }
    matching
        .into_iter()
        .max_by(|a, b| a.duration_ms.total_cmp(&b.duration_ms))
}

fn non_empty(s: &str) -> Option<String> {
    if s.is_empty() {
        None
    } else {
        Some(s.to_string())
    }
}

fn first_frame(symbolicated: &str, raw: &str) -> String {
    let source = if !symbolicated.is_empty() {
        symbolicated
    } else {
        raw
    };
    source
        .lines()
        .find(|l| !l.trim().is_empty())
        .map(|l| format!(" @ {}", l.trim()))
        .unwrap_or_default()
}

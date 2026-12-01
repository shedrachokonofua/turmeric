//! Click-to-root-cause correlation (spec §13).
//!
//! Links frustrated or failing user actions → browser network requests or
//! frontend exceptions → backend `otel.otel_traces` slowest/failing spans.

use chrono::{DateTime, TimeDelta, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::types::{DebugTraceSpan, SessionBundleInput};

const CORRELATION_WINDOW_SECS: i64 = 5;

/// One step in a causal chain from user action to root cause.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct CausalLink {
    pub layer: String,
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
    pub confidence: f32,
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
            layer: "ui".into(),
            ts: ev.ts,
            description: format!("{} on \"{}\"", ev.event, el),
            trace_id: non_empty(&ev.trace_id),
            fingerprint: None,
            duration_ms: None,
        }];

        // Find network errors/slow calls within [-1s, +5s] of the click.
        let mut matched_net = None;
        for net in &input.network {
            let delta = net.ts - ev.ts;
            if delta >= TimeDelta::seconds(-1)
                && delta <= window
                && (net.status.is_some_and(|s| s >= 400)
                    || !net.error.is_empty()
                    || net.duration_ms >= 1500.0)
            {
                matched_net = Some(net);
                break;
            }
        }
        if let Some(net) = matched_net {
            let status = net
                .status
                .map(|s| s.to_string())
                .unwrap_or_else(|| "network_error".into());
            chain.push(CausalLink {
                layer: "network".into(),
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
        for err in &input.errors {
            if err.kind == "console" && err.level != "error" {
                continue;
            }
            let delta = err.ts - ev.ts;
            if delta >= TimeDelta::zero() && delta <= window {
                chain.push(CausalLink {
                    layer: "frontend_error".into(),
                    ts: err.ts,
                    description: format!("{}: {}", err.error_type, err.message),
                    trace_id: non_empty(&err.trace_id),
                    fingerprint: non_empty(&err.fingerprint),
                    duration_ms: None,
                });
                break;
            }
        }

        let has_backend = chain.iter().any(|l| l.layer == "backend_trace");
        let has_net = chain.iter().any(|l| l.layer == "network");
        let has_err = chain.iter().any(|l| l.layer == "frontend_error");
        let (category, confidence, summary) = if has_backend {
            let last = chain.last().unwrap();
            (
                "backend_failure",
                0.92,
                format!(
                    "{} on \"{el}\" caused by backend {}",
                    ev.event, last.description
                ),
            )
        } else if has_net {
            let net_link = chain.iter().find(|l| l.layer == "network").unwrap();
            (
                "api_failure",
                0.85,
                format!(
                    "{} on \"{el}\" linked to {}",
                    ev.event, net_link.description
                ),
            )
        } else if has_err {
            let err_link = chain.iter().find(|l| l.layer == "frontend_error").unwrap();
            (
                "frontend_exception",
                0.88,
                format!("{} on \"{el}\" threw {}", ev.event, err_link.description),
            )
        } else {
            (
                "ui_unresponsive",
                0.60,
                format!(
                    "{} on \"{el}\" had no network or exception side-effect (likely broken handler or disabled state)",
                    ev.event
                ),
            )
        };

        findings.push(RootCauseFinding {
            category: category.into(),
            confidence,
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
            confidence: 0.80,
            summary: format!("Unhandled {} on {}", err.error_type, err.url),
            chain,
        });
    }

    findings.sort_by(|a, b| b.confidence.total_cmp(&a.confidence));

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

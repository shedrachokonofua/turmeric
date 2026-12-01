//! Compact, citeable session dossier builder (spec §14).

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::types::{DebugSessionSummary, SessionBundleInput};

const MAX_DOSSIER_ENTRIES: usize = 250;

/// One chronological entry in a session dossier with a stable citation id.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct DossierEntry {
    /// Stable citation label, e.g. `E1`, `N4`, `ERR2`, `T1`.
    pub cite: String,
    pub offset_ms: i64,
    pub ts: DateTime<Utc>,
    pub channel: String,
    pub severity: String,
    pub headline: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
}

/// Highlighted anomaly or breakage moment in the session.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct KeyMoment {
    pub cite: String,
    pub offset_ms: i64,
    pub category: String,
    pub summary: String,
}

/// Complete session dossier ready for AI agents or human reviewers.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct SessionDossier {
    pub project_slug: String,
    pub session_id: String,
    pub summary: DebugSessionSummary,
    pub key_moments: Vec<KeyMoment>,
    pub entries: Vec<DossierEntry>,
    pub truncated: bool,
    pub total_entries: usize,
    pub markdown: String,
}

/// Build a compact, citeable chronological dossier from a session's telemetry.
pub fn build_dossier(input: &SessionBundleInput) -> SessionDossier {
    let start = input.summary.start;
    let mut entries = Vec::new();
    let mut key_moments = Vec::new();

    for (idx, ev) in input.events.iter().enumerate() {
        let cite = format!("E{}", idx + 1);
        let offset_ms = (ev.ts - start).num_milliseconds();
        let is_frustration = is_frustration_event(&ev.event);
        let severity = if is_frustration { "warn" } else { "info" }.to_string();
        let headline = format_event_headline(&ev.event, &ev.properties);
        let detail = ev
            .properties
            .get("$current_url")
            .and_then(Value::as_str)
            .map(|u| format!("url={u}"));
        if is_frustration {
            key_moments.push(KeyMoment {
                cite: cite.clone(),
                offset_ms,
                category: "frustration".into(),
                summary: headline.clone(),
            });
        }
        entries.push(DossierEntry {
            cite,
            offset_ms,
            ts: ev.ts,
            channel: "event".into(),
            severity,
            headline,
            detail,
            trace_id: non_empty(&ev.trace_id),
        });
    }

    for (idx, net) in input.network.iter().enumerate() {
        let cite = format!("N{}", idx + 1);
        let offset_ms = (net.ts - start).num_milliseconds();
        let failed = net.status.is_some_and(|s| s >= 400) || !net.error.is_empty();
        let slow = net.duration_ms >= 1500.0;
        let severity = if failed {
            "error"
        } else if slow {
            "warn"
        } else {
            "info"
        }
        .to_string();
        let status_label = net
            .status
            .map(|s| s.to_string())
            .unwrap_or_else(|| "ERR".into());
        let headline = format!(
            "{} {} -> {} ({:.0}ms)",
            net.method, net.path, status_label, net.duration_ms
        );
        let mut detail_parts = Vec::new();
        if !net.error.is_empty() {
            detail_parts.push(format!("error={}", truncate(&net.error, 200)));
        }
        if failed && !net.response_body.is_empty() {
            detail_parts.push(format!("response={}", truncate(&net.response_body, 280)));
        }
        if failed || slow {
            key_moments.push(KeyMoment {
                cite: cite.clone(),
                offset_ms,
                category: if failed {
                    "network_error"
                } else {
                    "slow_network"
                }
                .into(),
                summary: headline.clone(),
            });
        }
        entries.push(DossierEntry {
            cite,
            offset_ms,
            ts: net.ts,
            channel: "network".into(),
            severity,
            headline,
            detail: if detail_parts.is_empty() {
                None
            } else {
                Some(detail_parts.join(" | "))
            },
            trace_id: non_empty(&net.trace_id),
        });
    }

    for (idx, err) in input.errors.iter().enumerate() {
        let cite = format!("ERR{}", idx + 1);
        let offset_ms = (err.ts - start).num_milliseconds();
        let is_console_non_err = err.kind == "console" && err.level != "error";
        let severity = if is_console_non_err {
            err.level.clone()
        } else {
            "error".into()
        };
        let label = if err.kind == "console" {
            format!("console.{}", err.level)
        } else if err.error_type.is_empty() {
            err.kind.clone()
        } else {
            err.error_type.clone()
        };
        let headline = format!("{label}: {}", truncate(&err.message, 200));
        let stack = if !err.symbolicated_stack.is_empty() {
            Some(first_lines(&err.symbolicated_stack, 5))
        } else if !err.raw_stack.is_empty() {
            Some(first_lines(&err.raw_stack, 5))
        } else {
            None
        };
        if !is_console_non_err {
            key_moments.push(KeyMoment {
                cite: cite.clone(),
                offset_ms,
                category: "error".into(),
                summary: headline.clone(),
            });
        }
        entries.push(DossierEntry {
            cite,
            offset_ms,
            ts: err.ts,
            channel: if err.kind == "console" {
                "console"
            } else {
                "error"
            }
            .into(),
            severity,
            headline,
            detail: stack,
            trace_id: non_empty(&err.trace_id),
        });
    }

    for (idx, vital) in input.vitals.iter().enumerate() {
        if vital.rating == "good" {
            continue;
        }
        let cite = format!("V{}", idx + 1);
        let offset_ms = (vital.ts - start).num_milliseconds();
        let severity = if vital.rating == "poor" {
            "warn"
        } else {
            "info"
        }
        .to_string();
        let headline = format!(
            "Vital {} = {:.1} ({})",
            vital.name.to_uppercase(),
            vital.value,
            vital.rating
        );
        if vital.rating == "poor" {
            key_moments.push(KeyMoment {
                cite: cite.clone(),
                offset_ms,
                category: "poor_vital".into(),
                summary: headline.clone(),
            });
        }
        entries.push(DossierEntry {
            cite,
            offset_ms,
            ts: vital.ts,
            channel: "vital".into(),
            severity,
            headline,
            detail: non_empty(&vital.loaf_scripts).map(|s| truncate(&s, 200)),
            trace_id: None,
        });
    }

    for (idx, span) in input.traces.iter().enumerate() {
        let is_err = span.status_code.eq_ignore_ascii_case("STATUS_CODE_ERROR")
            || span.status_code.eq_ignore_ascii_case("ERROR");
        if !is_err && span.duration_ms < 250.0 && !span.parent_span_id.is_empty() {
            continue;
        }
        let cite = format!("T{}", idx + 1);
        let offset_ms = (span.timestamp - start).num_milliseconds();
        let headline = format!(
            "OTel {} {} ({:.1}ms, {})",
            span.service_name, span.span_name, span.duration_ms, span.status_code
        );
        if is_err {
            key_moments.push(KeyMoment {
                cite: cite.clone(),
                offset_ms,
                category: "backend_trace_error".into(),
                summary: headline.clone(),
            });
        }
        entries.push(DossierEntry {
            cite,
            offset_ms,
            ts: span.timestamp,
            channel: "trace".into(),
            severity: if is_err { "error" } else { "info" }.into(),
            headline,
            detail: non_empty(&span.status_message),
            trace_id: non_empty(&span.trace_id),
        });
    }

    entries.sort_by_key(|e| (e.ts, e.cite.clone()));
    key_moments.sort_by_key(|m| (m.offset_ms, m.cite.clone()));

    let total_entries = entries.len();
    let truncated = total_entries > MAX_DOSSIER_ENTRIES;
    if truncated {
        // Keep all high-severity entries plus earliest/latest context up to cap.
        let mut important: Vec<DossierEntry> = entries
            .iter()
            .filter(|e| e.severity == "error" || e.severity == "warn")
            .cloned()
            .collect();
        let remaining = MAX_DOSSIER_ENTRIES.saturating_sub(important.len());
        if remaining > 0 {
            let mut info: Vec<DossierEntry> = entries
                .iter()
                .filter(|e| e.severity != "error" && e.severity != "warn")
                .take(remaining)
                .cloned()
                .collect();
            important.append(&mut info);
        }
        important.truncate(MAX_DOSSIER_ENTRIES);
        important.sort_by_key(|e| (e.ts, e.cite.clone()));
        entries = important;
    }

    let markdown = render_markdown(input, &key_moments, &entries, truncated, total_entries);

    SessionDossier {
        project_slug: input.project_slug.clone(),
        session_id: input.summary.session_id.clone(),
        summary: input.summary.clone(),
        key_moments,
        entries,
        truncated,
        total_entries,
        markdown,
    }
}

fn render_markdown(
    input: &SessionBundleInput,
    key_moments: &[KeyMoment],
    entries: &[DossierEntry],
    truncated: bool,
    total_entries: usize,
) -> String {
    let s = &input.summary;
    let mut out = String::new();
    out.push_str(&format!(
        "# Session Dossier — {} ({})\n\n",
        s.session_id, input.project_slug
    ));
    out.push_str(&format!(
        "- **User:** `{}` | **Duration:** {:.1}s | **In Progress:** {}\n",
        s.distinct_id,
        s.duration_ms as f64 / 1000.0,
        s.in_progress
    ));
    out.push_str(&format!(
        "- **Entry → Exit:** `{}` → `{}`\n",
        s.entry_url, s.exit_url
    ));
    out.push_str(&format!(
        "- **Signals:** frustration={}/100, notability={}/100, errors={}, console_errors={}, net_errors={}/{}, replay_chunks={}\n\n",
        s.frustration_score,
        s.notability,
        s.error_count,
        s.console_error_count,
        s.network_error_count,
        s.network_count,
        s.replay_chunks
    ));

    if !key_moments.is_empty() {
        out.push_str("## Key Moments\n");
        for m in key_moments.iter().take(20) {
            out.push_str(&format!(
                "- `[{}]` **+{}ms** ({}) {}\n",
                m.cite, m.offset_ms, m.category, m.summary
            ));
        }
        out.push('\n');
    }

    out.push_str("## Chronological Timeline\n");
    if truncated {
        out.push_str(&format!(
            "*(Showing {} of {} entries; all errors/warnings retained.)*\n\n",
            entries.len(),
            total_entries
        ));
    }
    for e in entries {
        let trace_tag = e
            .trace_id
            .as_deref()
            .map(|t| format!(" `trace:{}`", &t[..t.len().min(12)]))
            .unwrap_or_default();
        out.push_str(&format!(
            "- `[{}]` **+{}ms** [{}] {}{}\n",
            e.cite,
            e.offset_ms,
            e.channel.to_uppercase(),
            e.headline,
            trace_tag
        ));
        if let Some(detail) = &e.detail {
            for line in detail.lines().take(4) {
                out.push_str(&format!("  > {line}\n"));
            }
        }
    }
    out
}

fn is_frustration_event(event: &str) -> bool {
    matches!(
        event,
        "$rageclick"
            | "$dead_click"
            | "$slow_click"
            | "$error_click"
            | "$api_error_click"
            | "$mouse_thrash"
            | "$excessive_scroll"
            | "$field_thrash"
            | "$back_and_forth"
    )
}

fn format_event_headline(event: &str, props: &Value) -> String {
    let el = props
        .get("$el_name")
        .or_else(|| props.get("$el_text"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let url = props
        .get("$current_url")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    match (event, el, url) {
        ("$pageview", _, Some(u)) => format!("Pageview {u}"),
        (ev, Some(name), _) => format!("{ev} on \"{}\"", truncate(name, 80)),
        (ev, None, Some(u)) => format!("{ev} ({})", truncate(u, 100)),
        (ev, None, None) => ev.to_string(),
    }
}

fn non_empty(s: &str) -> Option<String> {
    if s.is_empty() {
        None
    } else {
        Some(s.to_string())
    }
}

fn truncate(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        s.to_string()
    } else {
        let mut out: String = s.chars().take(max_chars).collect();
        out.push('…');
        out
    }
}

fn first_lines(s: &str, max_lines: usize) -> String {
    s.lines().take(max_lines).collect::<Vec<_>>().join("\n")
}

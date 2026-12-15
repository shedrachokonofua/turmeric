//! Derived UX diagnostics: form analytics, third-party script tax,
//! low-engagement / dead UI elements, and SSR hydration mismatches (spec §13).

use std::collections::{BTreeMap, BTreeSet};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::types::{DebugError, DebugEvent, DebugNetwork};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct FormDiagnostic {
    pub form_selector: String,
    pub path: String,
    pub sessions_started: usize,
    pub sessions_submitted: usize,
    pub completion_rate: f64,
    pub field_interactions: usize,
    pub abandonment_count: usize,
    pub error_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ThirdPartyTaxEntry {
    pub host: String,
    pub request_count: usize,
    pub error_count: usize,
    pub error_rate: f64,
    pub total_duration_ms: u64,
    pub avg_duration_ms: u64,
    pub p95_duration_ms: u64,
    pub total_response_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct DeadElementDiagnostic {
    pub selector: String,
    pub path: String,
    pub total_clicks: usize,
    pub frustrated_clicks: usize,
    pub frustration_rate: f64,
    pub affected_sessions: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct HydrationDiagnostic {
    pub route: String,
    pub occurrence_count: usize,
    pub affected_occurrences: usize,
    pub sample_message: String,
    pub sample_fingerprint: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ResponsiveIssueDiagnostic {
    pub issue_kind: String,
    pub path: String,
    pub selector: String,
    pub occurrence_count: usize,
    pub affected_sessions: usize,
    pub min_viewport_width: u64,
    pub max_viewport_width: u64,
    pub worst_metric: f64,
    pub metric_unit: String,
    pub summary: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct UxDiagnosticsReport {
    pub forms: Vec<FormDiagnostic>,
    pub third_party_tax: Vec<ThirdPartyTaxEntry>,
    pub dead_or_frustrating_elements: Vec<DeadElementDiagnostic>,
    pub hydration_mismatches: Vec<HydrationDiagnostic>,
    pub responsive_issues: Vec<ResponsiveIssueDiagnostic>,
}

/// Analyze cross-session events, network calls, and errors to surface UX regressions.
///
/// `first_party_hosts` lists domains owned by the app itself; requests to other
/// hosts are classified as third-party script/API tax. If empty, the most common
/// page host seen in `events` is inferred as first-party.
pub fn analyze_ux_diagnostics(
    events: &[DebugEvent],
    network: &[DebugNetwork],
    errors: &[DebugError],
    first_party_hosts: &[String],
) -> UxDiagnosticsReport {
    let first_party = resolve_first_party_hosts(events, first_party_hosts);
    UxDiagnosticsReport {
        forms: compute_form_analytics(events, errors),
        third_party_tax: compute_third_party_tax(network, &first_party),
        dead_or_frustrating_elements: compute_dead_elements(events),
        hydration_mismatches: compute_hydration_diagnostics(errors),
        responsive_issues: compute_responsive_issues(events),
    }
}

fn prop_str<'a>(ev: &'a DebugEvent, keys: &[&str]) -> &'a str {
    for k in keys {
        if let Some(s) = ev.properties.get(*k).and_then(|v| v.as_str())
            && !s.is_empty()
        {
            return s;
        }
    }
    ""
}

fn event_url(ev: &DebugEvent) -> &str {
    prop_str(ev, &["$current_url", "url"])
}

fn event_path(ev: &DebugEvent) -> String {
    let p = prop_str(ev, &["$pathname", "path"]);
    if !p.is_empty() {
        return p.to_string();
    }
    extract_path(event_url(ev))
}

fn format_element_selector(el: &serde_json::Value) -> String {
    let tag = el.get("tag").and_then(|v| v.as_str()).unwrap_or("");
    if tag.is_empty() {
        return String::new();
    }
    let mut out = tag.to_string();
    if let Some(id) = el
        .get("id")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
    {
        out.push('#');
        out.push_str(id);
    }
    if let Some(classes) = el.get("classes").and_then(|v| v.as_array()) {
        for class in classes
            .iter()
            .filter_map(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .take(3)
        {
            out.push('.');
            out.push_str(class);
        }
    }
    out
}

fn event_selector(ev: &DebugEvent) -> String {
    let explicit = prop_str(
        ev,
        &[
            "$element_selector",
            "$selector",
            "selector",
            "$el_selector",
            "element_selector",
        ],
    );
    if !explicit.is_empty() {
        return explicit.to_string();
    }
    if let Some(first) = ev
        .properties
        .get("$elements")
        .and_then(|v| v.as_array())
        .and_then(|arr| arr.first())
    {
        let derived = format_element_selector(first);
        if !derived.is_empty() {
            return derived;
        }
    }
    prop_str(ev, &["$el_name"]).to_string()
}

fn enclosing_form_selector(ev: &DebugEvent) -> Option<String> {
    let elements = ev.properties.get("$elements")?.as_array()?;
    for el in elements {
        if el.get("tag").and_then(|v| v.as_str()) == Some("form") {
            let sel = format_element_selector(el);
            if !sel.is_empty() {
                return Some(sel);
            }
        }
    }
    None
}

fn has_form_or_field_element(ev: &DebugEvent) -> bool {
    let Some(elements) = ev.properties.get("$elements").and_then(|v| v.as_array()) else {
        return false;
    };
    let target_is_field = elements
        .first()
        .and_then(|el| el.get("tag"))
        .and_then(|v| v.as_str())
        .is_some_and(|tag| matches!(tag, "form" | "input" | "select" | "textarea"));
    target_is_field
        || elements
            .iter()
            .any(|el| el.get("tag").and_then(|v| v.as_str()) == Some("form"))
}

fn extract_host(url: &str) -> Option<String> {
    let rest = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))?;
    let authority = rest.split(['/', '?', '#']).next()?;
    let host = authority.split('@').next_back()?;
    let host_only = host.split(':').next()?;
    if host_only.is_empty() {
        None
    } else {
        Some(host_only.to_ascii_lowercase())
    }
}

fn extract_path(url: &str) -> String {
    url.split("://")
        .nth(1)
        .and_then(|rest| {
            rest.find('/').map(|i| {
                rest[i..]
                    .split(['?', '#'])
                    .next()
                    .unwrap_or("/")
                    .to_string()
            })
        })
        .unwrap_or_else(|| "/".to_string())
}

fn resolve_first_party_hosts(events: &[DebugEvent], explicit: &[String]) -> BTreeSet<String> {
    if !explicit.is_empty() {
        return explicit.iter().map(|h| h.to_ascii_lowercase()).collect();
    }
    let mut host_counts: BTreeMap<String, usize> = BTreeMap::new();
    for ev in events {
        if let Some(host) = extract_host(event_url(ev)) {
            *host_counts.entry(host).or_insert(0) += 1;
        }
    }
    let mut result = BTreeSet::new();
    if let Some((top_host, _)) = host_counts.into_iter().max_by_key(|(_, c)| *c) {
        result.insert(top_host);
    }
    result
}

fn compute_form_analytics(events: &[DebugEvent], errors: &[DebugError]) -> Vec<FormDiagnostic> {
    struct FormAcc {
        started: BTreeSet<String>,
        submitted: BTreeSet<String>,
        interactions: usize,
        errors: usize,
    }

    let mut forms: BTreeMap<(String, String), FormAcc> = BTreeMap::new();
    for ev in events {
        let name = ev.event.as_str();
        let event_type = prop_str(ev, &["$event_type"]);
        let selector_raw = event_selector(ev);
        let form_sel = enclosing_form_selector(ev);
        let is_submit = name == "$form_submit"
            || name == "submit"
            || (name == "$autocapture" && event_type == "submit");
        let is_field = name == "$input"
            || name == "$change"
            || name == "$focus"
            || name == "$form_start"
            || (name == "$autocapture"
                && (event_type == "change"
                    || has_form_or_field_element(ev)
                    || selector_raw.contains("form")
                    || selector_raw.contains("input")
                    || selector_raw.contains("select")
                    || selector_raw.contains("textarea")));
        if !is_submit && !is_field {
            continue;
        }
        let selector = if let Some(form) = form_sel {
            form
        } else if selector_raw.is_empty() {
            "form".to_string()
        } else {
            selector_raw
        };
        let path = event_path(ev);
        let entry = forms.entry((selector, path)).or_insert_with(|| FormAcc {
            started: BTreeSet::new(),
            submitted: BTreeSet::new(),
            interactions: 0,
            errors: 0,
        });
        entry.interactions += 1;
        let sid = if ev.session_id.is_empty() {
            ev.uuid.to_string()
        } else {
            ev.session_id.clone()
        };
        entry.started.insert(sid.clone());
        if is_submit {
            entry.submitted.insert(sid);
        }
    }

    for err in errors {
        let msg_lower = err.message.to_ascii_lowercase();
        if msg_lower.contains("form") || msg_lower.contains("validation") {
            let path = extract_path(&err.url);
            for ((_, form_path), acc) in &mut forms {
                if *form_path == path {
                    acc.errors += 1;
                }
            }
        }
    }

    let mut out: Vec<FormDiagnostic> = forms
        .into_iter()
        .map(|((form_selector, path), acc)| {
            let started = acc.started.len();
            let submitted = acc.submitted.len();
            let completion_rate = if started == 0 {
                0.0
            } else {
                ((submitted as f64 / started as f64) * 1000.0).round() / 1000.0
            };
            FormDiagnostic {
                form_selector,
                path,
                sessions_started: started,
                sessions_submitted: submitted,
                completion_rate,
                field_interactions: acc.interactions,
                abandonment_count: started.saturating_sub(submitted),
                error_count: acc.errors,
            }
        })
        .collect();
    out.sort_by(|a, b| {
        b.abandonment_count
            .cmp(&a.abandonment_count)
            .then_with(|| b.field_interactions.cmp(&a.field_interactions))
    });
    out
}

fn compute_third_party_tax(
    network: &[DebugNetwork],
    first_party: &BTreeSet<String>,
) -> Vec<ThirdPartyTaxEntry> {
    struct HostAcc {
        durations: Vec<u64>,
        errors: usize,
        bytes: u64,
    }

    let mut by_host: BTreeMap<String, HostAcc> = BTreeMap::new();
    for req in network {
        let host = if !req.host.is_empty() {
            req.host.to_ascii_lowercase()
        } else if let Some(h) = extract_host(&req.url) {
            h
        } else {
            continue;
        };
        if first_party.contains(&host) {
            continue;
        }
        let acc = by_host.entry(host).or_insert_with(|| HostAcc {
            durations: Vec::new(),
            errors: 0,
            bytes: 0,
        });
        acc.durations.push(req.duration_ms.max(0.0).round() as u64);
        let is_err = match req.status {
            None | Some(0) => req.initiator != "resource" || !req.error.is_empty(),
            Some(code) => code >= 400,
        } || !req.error.is_empty();
        if is_err {
            acc.errors += 1;
        }
        acc.bytes = acc.bytes.saturating_add(req.response_body.len() as u64);
    }

    let mut out: Vec<ThirdPartyTaxEntry> = by_host
        .into_iter()
        .map(|(host, mut acc)| {
            acc.durations.sort_unstable();
            let count = acc.durations.len();
            let total: u64 = acc.durations.iter().copied().sum();
            let avg = if count == 0 { 0 } else { total / count as u64 };
            let p95_idx = ((count as f64) * 0.95).ceil() as usize;
            let p95 = acc
                .durations
                .get(p95_idx.saturating_sub(1).min(count.saturating_sub(1)))
                .copied()
                .unwrap_or(0);
            let error_rate = if count == 0 {
                0.0
            } else {
                ((acc.errors as f64 / count as f64) * 1000.0).round() / 1000.0
            };
            ThirdPartyTaxEntry {
                host,
                request_count: count,
                error_count: acc.errors,
                error_rate,
                total_duration_ms: total,
                avg_duration_ms: avg,
                p95_duration_ms: p95,
                total_response_bytes: acc.bytes,
            }
        })
        .collect();
    out.sort_by_key(|a| std::cmp::Reverse(a.total_duration_ms));
    out
}

fn compute_dead_elements(events: &[DebugEvent]) -> Vec<DeadElementDiagnostic> {
    struct ElemAcc {
        total_clicks: usize,
        frustrated: usize,
        sessions: BTreeSet<String>,
    }

    let mut by_elem: BTreeMap<(String, String), ElemAcc> = BTreeMap::new();
    for ev in events {
        let is_frustrated = matches!(
            ev.event.as_str(),
            "$rageclick"
                | "$dead_click"
                | "$deadclick"
                | "$error_click"
                | "$errorclick"
                | "$api_error_click"
                | "$slow_click"
        );
        let event_type = prop_str(ev, &["$event_type"]);
        let is_click = is_frustrated
            || ev.event == "$click"
            || (ev.event == "$autocapture" && matches!(event_type, "" | "click"));
        let selector = event_selector(ev);
        if !is_click || selector.is_empty() {
            continue;
        }
        let path = event_path(ev);
        let acc = by_elem.entry((selector, path)).or_insert_with(|| ElemAcc {
            total_clicks: 0,
            frustrated: 0,
            sessions: BTreeSet::new(),
        });
        acc.total_clicks += usize::from(!is_frustrated);
        if is_frustrated {
            acc.frustrated += 1;
        }
        let sid = if ev.session_id.is_empty() {
            ev.uuid.to_string()
        } else {
            ev.session_id.clone()
        };
        acc.sessions.insert(sid);
    }

    let mut out: Vec<DeadElementDiagnostic> = by_elem
        .into_iter()
        .filter(|(_, acc)| acc.frustrated > 0)
        .map(|((selector, path), acc)| {
            let frustration_rate = if acc.total_clicks == 0 {
                0.0
            } else {
                ((acc.frustrated as f64 / acc.total_clicks as f64) * 1000.0).round() / 1000.0
            };
            DeadElementDiagnostic {
                selector,
                path,
                total_clicks: acc.total_clicks,
                frustrated_clicks: acc.frustrated,
                frustration_rate,
                affected_sessions: acc.sessions.len(),
            }
        })
        .collect();
    out.sort_by(|a, b| {
        b.frustrated_clicks
            .cmp(&a.frustrated_clicks)
            .then_with(|| b.total_clicks.cmp(&a.total_clicks))
    });
    out
}

fn compute_hydration_diagnostics(errors: &[DebugError]) -> Vec<HydrationDiagnostic> {
    struct HydAcc {
        count: usize,
        ids: BTreeSet<String>,
        sample_message: String,
        sample_fingerprint: String,
    }

    let mut by_route: BTreeMap<String, HydAcc> = BTreeMap::new();
    for err in errors {
        let lower = err.message.to_ascii_lowercase();
        let is_hydration = lower.contains("hydrat")
            || lower.contains("mismatch")
            || lower.contains("minified react error #418")
            || lower.contains("minified react error #423")
            || lower.contains("minified react error #425")
            || lower.contains("svelte_hydration");
        if !is_hydration {
            continue;
        }
        let route = extract_path(&err.url);
        let acc = by_route.entry(route).or_insert_with(|| HydAcc {
            count: 0,
            ids: BTreeSet::new(),
            sample_message: err.message.clone(),
            sample_fingerprint: err.fingerprint.clone(),
        });
        acc.count += 1;
        acc.ids.insert(err.uuid.to_string());
    }

    let mut out: Vec<HydrationDiagnostic> = by_route
        .into_iter()
        .map(|(route, acc)| HydrationDiagnostic {
            route,
            occurrence_count: acc.count,
            affected_occurrences: acc.ids.len(),
            sample_message: acc.sample_message,
            sample_fingerprint: acc.sample_fingerprint,
        })
        .collect();
    out.sort_by_key(|a| std::cmp::Reverse(a.occurrence_count));
    out
}

fn compute_responsive_issues(events: &[DebugEvent]) -> Vec<ResponsiveIssueDiagnostic> {
    struct Acc {
        occurrences: usize,
        sessions: BTreeSet<String>,
        min_vw: u64,
        max_vw: u64,
        worst_metric: f64,
        lower_is_worse: bool,
        metric_unit: String,
        axis: String,
    }

    let mut by_key: BTreeMap<(String, String, String), Acc> = BTreeMap::new();

    for ev in events {
        if ev.event != "$responsive_issue" {
            continue;
        }
        let kind = prop_str(ev, &["$issue_kind", "issue_kind"]).to_string();
        if kind.is_empty() {
            continue;
        }
        let path = event_path(ev);
        let selector = {
            let s = event_selector(ev);
            if s.is_empty() {
                "document".to_string()
            } else {
                s
            }
        };
        let vw = ev
            .properties
            .get("$viewport_width")
            .and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_f64().map(|f| f.max(0.0).round() as u64))
            })
            .unwrap_or(0);

        let (metric, lower_is_worse, unit, axis) = match kind.as_str() {
            "horizontal_overflow" => (
                ev.properties
                    .get("$overflow_px")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(0.0),
                false,
                "px",
                "",
            ),
            "chrome_crowding" => (
                (ev.properties
                    .get("$chrome_ratio")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(0.0)
                    * 100.0)
                    .round(),
                false,
                "%",
                prop_str(ev, &["$chrome_axis"]),
            ),
            "small_tap_target" => {
                let tw = ev
                    .properties
                    .get("$target_width")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(0.0);
                let th = ev
                    .properties
                    .get("$target_height")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(0.0);
                (tw.min(th), true, "px", "")
            }
            "crowded_tap_targets" => (
                ev.properties
                    .get("$gap_px")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(0.0),
                true,
                "px",
                "",
            ),
            "pinch_zoom" => (
                ev.properties
                    .get("$zoom_scale")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(1.0),
                false,
                "x",
                "",
            ),
            "input_auto_zoom" => (
                ev.properties
                    .get("$font_size_px")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(0.0),
                true,
                "px",
                "",
            ),
            "keyboard_occlusion" => (
                ev.properties
                    .get("$occluded_px")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(0.0),
                false,
                "px",
                "",
            ),
            _ => (0.0, false, "", ""),
        };

        let acc = by_key.entry((kind, path, selector)).or_insert_with(|| Acc {
            occurrences: 0,
            sessions: BTreeSet::new(),
            min_vw: if vw > 0 { vw } else { u64::MAX },
            max_vw: vw,
            worst_metric: metric,
            lower_is_worse,
            metric_unit: unit.to_string(),
            axis: axis.to_string(),
        });
        acc.occurrences += 1;
        if !ev.session_id.is_empty() {
            acc.sessions.insert(ev.session_id.clone());
        }
        if vw > 0 {
            acc.min_vw = acc.min_vw.min(vw);
            acc.max_vw = acc.max_vw.max(vw);
        }
        if acc.lower_is_worse {
            if metric < acc.worst_metric {
                acc.worst_metric = metric;
            }
        } else if metric > acc.worst_metric {
            acc.worst_metric = metric;
        }
        if acc.axis.is_empty() && !axis.is_empty() {
            acc.axis = axis.to_string();
        }
    }

    let mut out: Vec<ResponsiveIssueDiagnostic> = by_key
        .into_iter()
        .map(|((issue_kind, path, selector), acc)| {
            let min_vw = if acc.min_vw == u64::MAX {
                0
            } else {
                acc.min_vw
            };
            let max_vw = acc.max_vw;
            let vw_label = if min_vw == 0 {
                String::new()
            } else if min_vw == max_vw {
                format!(" at {min_vw}px wide")
            } else {
                format!(" at {min_vw}-{max_vw}px wide")
            };
            let worst_rounded = (acc.worst_metric * 100.0).round() / 100.0;
            let summary = match issue_kind.as_str() {
                "horizontal_overflow" => {
                    format!(
                        "Overflows viewport by up to {:.0}px{vw_label}",
                        worst_rounded
                    )
                }
                "chrome_crowding" => {
                    let axis = if acc.axis == "height" {
                        "height"
                    } else {
                        "width"
                    };
                    format!(
                        "Sticky/fixed chrome eats up to {:.0}% of viewport {axis}{vw_label}",
                        worst_rounded
                    )
                }
                "small_tap_target" => {
                    format!(
                        "Undersized tap target (min {:.0}px, <36px){vw_label}",
                        worst_rounded
                    )
                }
                "crowded_tap_targets" => {
                    format!(
                        "Adjacent tap targets only {:.0}px apart{vw_label}",
                        worst_rounded
                    )
                }
                "pinch_zoom" => {
                    format!("User pinched to {:.2}x zoom{vw_label}", worst_rounded)
                }
                "input_auto_zoom" => {
                    format!(
                        "Input font-size {:.1}px (<16px triggers mobile auto-zoom){vw_label}",
                        worst_rounded
                    )
                }
                "keyboard_occlusion" => {
                    format!(
                        "Virtual keyboard covered input by {:.0}px{vw_label}",
                        worst_rounded
                    )
                }
                _ => format!("{issue_kind}{vw_label}"),
            };
            ResponsiveIssueDiagnostic {
                issue_kind,
                path,
                selector,
                occurrence_count: acc.occurrences,
                affected_sessions: acc.sessions.len().max(1),
                min_viewport_width: min_vw,
                max_viewport_width: max_vw,
                worst_metric: worst_rounded,
                metric_unit: acc.metric_unit,
                summary,
            }
        })
        .collect();

    out.sort_by(|a, b| {
        b.affected_sessions
            .cmp(&a.affected_sessions)
            .then_with(|| b.occurrence_count.cmp(&a.occurrence_count))
            .then_with(|| a.issue_kind.cmp(&b.issue_kind))
    });
    out
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use chrono::Utc;
    use serde_json::json;
    use uuid::Uuid;

    use super::*;

    #[test]
    fn analyzes_forms_third_party_dead_elements_and_hydration() {
        let now = Utc::now();
        let events = vec![
            DebugEvent {
                uuid: Uuid::from_u128(1),
                event: "$form_start".into(),
                distinct_id: "u1".into(),
                session_id: "s1".into(),
                ts: now,
                properties: json!({
                    "$current_url": "https://home.shdr.ch/settings",
                    "$pathname": "/settings",
                    "$element_selector": "form#profile"
                }),
                release: "v1".into(),
                trace_id: String::new(),
                span_id: String::new(),
            },
            DebugEvent {
                uuid: Uuid::from_u128(2),
                event: "$form_submit".into(),
                distinct_id: "u1".into(),
                session_id: "s1".into(),
                ts: now,
                properties: json!({
                    "$current_url": "https://home.shdr.ch/settings",
                    "$pathname": "/settings",
                    "$element_selector": "form#profile"
                }),
                release: "v1".into(),
                trace_id: String::new(),
                span_id: String::new(),
            },
            DebugEvent {
                uuid: Uuid::from_u128(3),
                event: "$form_start".into(),
                distinct_id: "u2".into(),
                session_id: "s2".into(),
                ts: now,
                properties: json!({
                    "$current_url": "https://home.shdr.ch/settings",
                    "$pathname": "/settings",
                    "$element_selector": "form#profile"
                }),
                release: "v1".into(),
                trace_id: String::new(),
                span_id: String::new(),
            },
            DebugEvent {
                uuid: Uuid::from_u128(4),
                event: "$deadclick".into(),
                distinct_id: "u2".into(),
                session_id: "s2".into(),
                ts: now,
                properties: json!({
                    "$current_url": "https://home.shdr.ch/settings",
                    "$pathname": "/settings",
                    "$element_selector": "button.save-broken"
                }),
                release: "v1".into(),
                trace_id: String::new(),
                span_id: String::new(),
            },
        ];

        let network = vec![
            DebugNetwork {
                interaction_id: String::new(),
                uuid: Uuid::from_u128(5),
                ts: now,
                method: "GET".into(),
                url: "https://home.shdr.ch/api/profile".into(),
                host: "home.shdr.ch".into(),
                path: "/api/profile".into(),
                status: Some(200),
                initiator: "fetch".into(),
                duration_ms: 45.0,
                request_headers: BTreeMap::new(),
                response_headers: BTreeMap::new(),
                request_body: String::new(),
                response_body: "{}".into(),
                trace_id: String::new(),
                span_id: String::new(),
                error: String::new(),
            },
            DebugNetwork {
                interaction_id: String::new(),
                uuid: Uuid::from_u128(6),
                ts: now,
                method: "GET".into(),
                url: "https://cdn.widget.example/bundle.js".into(),
                host: "cdn.widget.example".into(),
                path: "/bundle.js".into(),
                status: Some(503),
                initiator: "script".into(),
                duration_ms: 920.0,
                request_headers: BTreeMap::new(),
                response_headers: BTreeMap::new(),
                request_body: String::new(),
                response_body: "error".into(),
                trace_id: String::new(),
                span_id: String::new(),
                error: String::new(),
            },
        ];

        let errors = vec![DebugError {
            interaction_id: String::new(),
            uuid: Uuid::from_u128(7),
            ts: now,
            kind: "error".into(),
            level: "error".into(),
            error_type: "Error".into(),
            message: "Minified React error #418: Hydration failed".into(),
            raw_stack: String::new(),
            symbolicated_stack: String::new(),
            fingerprint: "fp-hyd-1".into(),
            args: String::new(),
            release: "v1.2.3".into(),
            url: "https://home.shdr.ch/settings?tab=1".into(),
            trace_id: String::new(),
        }];

        let report = analyze_ux_diagnostics(&events, &network, &errors, &[]);
        assert_eq!(report.forms.len(), 1);
        assert_eq!(report.forms[0].sessions_started, 2);
        assert_eq!(report.forms[0].sessions_submitted, 1);
        assert_eq!(report.forms[0].abandonment_count, 1);
        assert_eq!(report.forms[0].completion_rate, 0.5);

        assert_eq!(report.third_party_tax.len(), 1);
        assert_eq!(report.third_party_tax[0].host, "cdn.widget.example");
        assert_eq!(report.third_party_tax[0].error_count, 1);
        assert_eq!(report.third_party_tax[0].p95_duration_ms, 920);

        assert_eq!(report.dead_or_frustrating_elements.len(), 1);
        assert_eq!(
            report.dead_or_frustrating_elements[0].selector,
            "button.save-broken"
        );

        assert_eq!(report.hydration_mismatches.len(), 1);
        assert_eq!(report.hydration_mismatches[0].route, "/settings");
    }

    #[test]
    fn analyzes_browser_sdk_elements_forms_and_frustration_events() {
        let now = Utc::now();
        let composer_elements = json!([
            { "tag": "button", "id": null, "classes": ["send", "svelte-ucw0c8"], "attributes": { "aria-label": "Send", "type": "submit" } },
            { "tag": "form", "id": null, "classes": ["composer", "svelte-ucw0c8"], "attributes": {} },
            { "tag": "body", "id": null, "classes": [], "attributes": {} }
        ]);
        let textarea_elements = json!([
            { "tag": "textarea", "id": null, "classes": ["svelte-ucw0c8"], "attributes": {} },
            { "tag": "form", "id": null, "classes": ["composer", "svelte-ucw0c8"], "attributes": {} }
        ]);
        let form_elements = json!([
            { "tag": "form", "id": null, "classes": ["composer", "svelte-ucw0c8"], "attributes": {} }
        ]);
        let events = vec![
            DebugEvent {
                uuid: Uuid::from_u128(10),
                event: "$autocapture".into(),
                distinct_id: "u1".into(),
                session_id: "s1".into(),
                ts: now,
                properties: json!({
                    "$current_url": "https://home.shdr.ch/threads/1",
                    "$pathname": "/threads/1",
                    "$event_type": "change",
                    "$el_name": "Reply",
                    "$elements": textarea_elements
                }),
                release: String::new(),
                trace_id: String::new(),
                span_id: String::new(),
            },
            DebugEvent {
                uuid: Uuid::from_u128(11),
                event: "$autocapture".into(),
                distinct_id: "u1".into(),
                session_id: "s1".into(),
                ts: now,
                properties: json!({
                    "$current_url": "https://home.shdr.ch/threads/1",
                    "$pathname": "/threads/1",
                    "$event_type": "submit",
                    "$elements": form_elements
                }),
                release: String::new(),
                trace_id: String::new(),
                span_id: String::new(),
            },
            DebugEvent {
                uuid: Uuid::from_u128(12),
                event: "$autocapture".into(),
                distinct_id: "u2".into(),
                session_id: "s2".into(),
                ts: now,
                properties: json!({
                    "$current_url": "https://home.shdr.ch/threads/1",
                    "$pathname": "/threads/1",
                    "$event_type": "click",
                    "$el_name": "Send",
                    "$elements": composer_elements
                }),
                release: String::new(),
                trace_id: String::new(),
                span_id: String::new(),
            },
            DebugEvent {
                uuid: Uuid::from_u128(13),
                event: "$api_error_click".into(),
                distinct_id: "u2".into(),
                session_id: "s2".into(),
                ts: now,
                properties: json!({
                    "$current_url": "https://home.shdr.ch/threads/1",
                    "$pathname": "/threads/1",
                    "$el_name": "Send",
                    "$elements": composer_elements
                }),
                release: String::new(),
                trace_id: String::new(),
                span_id: String::new(),
            },
            DebugEvent {
                uuid: Uuid::from_u128(14),
                event: "$dead_click".into(),
                distinct_id: "u2".into(),
                session_id: "s2".into(),
                ts: now,
                properties: json!({
                    "$current_url": "https://home.shdr.ch/threads/1",
                    "$pathname": "/threads/1",
                    "$el_name": "Broken",
                    "$elements": [{ "tag": "p", "id": null, "classes": [] }]
                }),
                release: String::new(),
                trace_id: String::new(),
                span_id: String::new(),
            },
        ];

        let report = analyze_ux_diagnostics(&events, &[], &[], &[]);
        assert_eq!(report.forms.len(), 1);
        assert_eq!(report.forms[0].form_selector, "form.composer.svelte-ucw0c8");
        assert_eq!(report.forms[0].sessions_started, 2);
        assert_eq!(report.forms[0].sessions_submitted, 1);
        assert_eq!(report.forms[0].completion_rate, 0.5);

        assert_eq!(report.dead_or_frustrating_elements.len(), 2);
        let send = report
            .dead_or_frustrating_elements
            .iter()
            .find(|e| e.selector == "button.send.svelte-ucw0c8")
            .expect("send button diagnosed");
        assert_eq!(send.total_clicks, 1);
        assert_eq!(send.frustrated_clicks, 1);
        assert_eq!(send.frustration_rate, 1.0);
        let dead_p = report
            .dead_or_frustrating_elements
            .iter()
            .find(|e| e.selector == "p")
            .expect("dead_click p diagnosed");
        assert_eq!(dead_p.frustrated_clicks, 1);
    }

    #[test]
    fn analyzes_responsive_ergonomics_and_ignores_opaque_resource_timing() {
        let now = Utc::now();
        let events = vec![
            DebugEvent {
                uuid: Uuid::from_u128(100),
                event: "$responsive_issue".into(),
                distinct_id: "u1".into(),
                session_id: "s1".into(),
                ts: now,
                properties: json!({
                    "$issue_kind": "chrome_crowding",
                    "$pathname": "/ui/pentest/runs",
                    "$viewport_width": 390,
                    "$chrome_axis": "width",
                    "$chrome_ratio": 0.57,
                    "$chrome_px": 224,
                    "$elements": [{ "tag": "aside", "id": null, "classes": ["sticky", "w-56"] }]
                }),
                release: String::new(),
                trace_id: String::new(),
                span_id: String::new(),
            },
            DebugEvent {
                uuid: Uuid::from_u128(101),
                event: "$responsive_issue".into(),
                distinct_id: "u2".into(),
                session_id: "s2".into(),
                ts: now,
                properties: json!({
                    "$issue_kind": "chrome_crowding",
                    "$pathname": "/ui/pentest/runs",
                    "$viewport_width": 707,
                    "$chrome_axis": "width",
                    "$chrome_ratio": 0.77,
                    "$chrome_px": 544,
                    "$elements": [{ "tag": "aside", "id": null, "classes": ["sticky", "w-56"] }]
                }),
                release: String::new(),
                trace_id: String::new(),
                span_id: String::new(),
            },
            DebugEvent {
                uuid: Uuid::from_u128(102),
                event: "$responsive_issue".into(),
                distinct_id: "u1".into(),
                session_id: "s1".into(),
                ts: now,
                properties: json!({
                    "$issue_kind": "small_tap_target",
                    "$pathname": "/ui/ndr/alerts",
                    "$viewport_width": 390,
                    "$target_width": 28,
                    "$target_height": 24,
                    "$elements": [{ "tag": "button", "id": null, "classes": ["bp-control"] }]
                }),
                release: String::new(),
                trace_id: String::new(),
                span_id: String::new(),
            },
        ];
        let network = vec![DebugNetwork {
            interaction_id: String::new(),
            uuid: Uuid::from_u128(103),
            ts: now,
            method: "GET".into(),
            url: "https://fonts.googleapis.com/css2?family=IBM+Plex+Sans".into(),
            host: "fonts.googleapis.com".into(),
            path: "/css2".into(),
            status: None,
            initiator: "resource".into(),
            duration_ms: 20.0,
            request_headers: BTreeMap::new(),
            response_headers: BTreeMap::new(),
            request_body: String::new(),
            response_body: String::new(),
            trace_id: String::new(),
            span_id: String::new(),
            error: String::new(),
        }];

        let report =
            analyze_ux_diagnostics(&events, &network, &[], &["metatron.home.shdr.ch".into()]);
        assert_eq!(report.responsive_issues.len(), 2);
        assert_eq!(report.responsive_issues[0].issue_kind, "chrome_crowding");
        assert_eq!(report.responsive_issues[0].affected_sessions, 2);
        assert_eq!(report.responsive_issues[0].min_viewport_width, 390);
        assert_eq!(report.responsive_issues[0].max_viewport_width, 707);
        assert_eq!(report.responsive_issues[0].worst_metric, 77.0);
        assert_eq!(report.responsive_issues[1].issue_kind, "small_tap_target");
        assert_eq!(report.responsive_issues[1].worst_metric, 24.0);

        // Opaque cross-origin PerformanceResourceTiming entry (status=None, initiator=resource) is not an error.
        assert_eq!(report.third_party_tax.len(), 1);
        assert_eq!(report.third_party_tax[0].error_count, 0);
        assert_eq!(report.third_party_tax[0].error_rate, 0.0);
    }
}

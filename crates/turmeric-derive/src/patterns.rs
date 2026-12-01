//! Drain3-style log, error, and URL template clustering (spec §15 `patterns`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

use regex::Regex;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

static UUID_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b")
        .expect("uuid regex")
});
static HEX_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b(?:0x)?[0-9a-fA-F]{12,}\b").expect("hex regex"));
static IP_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b").expect("ip regex"));
static NUM_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b\d+(?:\.\d+)?(?P<u>ms|s|us|ns|kb|mb|gb|px|%)?\b").expect("num regex")
});
static QUOTED_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#""[^"]{1,120}"|'[^']{1,120}'"#).expect("quoted regex"));

/// One clustered message template.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct PatternCluster {
    pub template: String,
    pub count: u64,
    pub sessions_affected: u64,
    pub sample: String,
}

/// Normalize a raw error/console/network message into a Drain3-style template.
pub fn normalize_template(raw: &str) -> String {
    let first_line = raw.lines().next().unwrap_or(raw).trim();
    let s = UUID_RE.replace_all(first_line, "<UUID>");
    let s = IP_RE.replace_all(&s, "<IP>");
    let s = HEX_RE.replace_all(&s, "<HEX>");
    let s = QUOTED_RE.replace_all(&s, "<STR>");
    let s = NUM_RE.replace_all(&s, "<NUM>$u");
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Cluster `(message, session_id)` pairs into ranked templates.
pub fn cluster_messages<'a>(
    items: impl IntoIterator<Item = (&'a str, &'a str)>,
    limit: usize,
) -> Vec<PatternCluster> {
    struct Acc {
        count: u64,
        sessions: BTreeSet<String>,
        sample: String,
    }
    let mut map: BTreeMap<String, Acc> = BTreeMap::new();
    for (msg, sid) in items {
        let tpl = normalize_template(msg);
        if tpl.is_empty() {
            continue;
        }
        let entry = map.entry(tpl).or_insert_with(|| Acc {
            count: 0,
            sessions: BTreeSet::new(),
            sample: msg
                .lines()
                .next()
                .unwrap_or(msg)
                .chars()
                .take(240)
                .collect(),
        });
        entry.count += 1;
        if !sid.is_empty() {
            entry.sessions.insert(sid.to_string());
        }
    }

    let mut out: Vec<PatternCluster> = map
        .into_iter()
        .map(|(template, acc)| PatternCluster {
            template,
            count: acc.count,
            sessions_affected: acc.sessions.len() as u64,
            sample: acc.sample,
        })
        .collect();
    out.sort_by(|a, b| {
        b.count
            .cmp(&a.count)
            .then_with(|| a.template.cmp(&b.template))
    });
    out.truncate(limit);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clusters_dynamic_ids_and_numbers() {
        let clusters = cluster_messages(
            [
                (
                    "Failed to load user 550e8400-e29b-41d4-a716-446655440000 after 42ms",
                    "s1",
                ),
                (
                    "Failed to load user 123e4567-e89b-12d3-a456-426614174000 after 105ms",
                    "s2",
                ),
                ("Network timeout at 10.0.2.3:8123", "s1"),
            ],
            10,
        );
        assert_eq!(clusters.len(), 2);
        assert_eq!(clusters[0].count, 2);
        assert_eq!(clusters[0].sessions_affected, 2);
        assert_eq!(
            clusters[0].template,
            "Failed to load user <UUID> after <NUM>ms"
        );
    }
}

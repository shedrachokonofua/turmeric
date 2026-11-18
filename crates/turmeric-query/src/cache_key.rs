//! The one cache key for an insight result (spec §11).
//!
//! Every admission and hit uses [`cache_key`]. The digest covers the validated
//! insight, so two sampling requests that round to the same `kept_slots` stay
//! distinct while their `requested_factor` differs. A relative window includes
//! the exact `now` the compiler binds, because the window ends at that instant.
//! An absolute window does not. `authority` is the server-resolved
//! [`crate::Authority`]: its id changes when the subject's bindings, an active
//! policy version or an active document changes, and its revision is monotonic
//! across empty, bound and empty again. A caller must not pass an authority
//! the client supplied.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{DateRange, Insight, References};

/// Bumped when a compiler change can alter a result the key would otherwise
/// treat as the same query. The stored result is the `QueryResult` JSON, so
/// this is the version a cache entry carries instead of copying one onto the
/// job row.
pub const COMPILER_VERSION: u32 = 1;

/// Definition versions the insight expands, keyed by kind then name.
///
/// A name the insight does not reference is absent, so editing an unused
/// definition does not change the key. A missing name is absent too: the
/// compiler rejects it before a result exists to cache.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DefinitionVersions {
    /// `virtual-events` versions, which also cover actions.
    pub virtual_events: BTreeMap<String, u64>,
    /// `property-rules` versions of derived names.
    pub property_rules: BTreeMap<String, u64>,
    /// `lookup-tables` versions of derived names, including lookup rows.
    pub lookup_tables: BTreeMap<String, u64>,
}

/// The identity of one cached result. `digest` is what a map stores; `tag` is
/// the same digest in the form ClickHouse accepts as `query_cache_tag`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheKey {
    /// SHA-256 hex of the canonical document.
    pub digest: String,
    /// `digest` with a `t` prefix, safe as a ClickHouse settings string.
    pub tag: String,
}
/// The project's durable data generations (`project_data_marks`). A late or
/// offline event advances `events` even when it is older than every stored
/// row, and a mapping write advances `identity`, so both caches' keys move
/// when the write commits. The definitions and settings generations are
/// carried too: the definition versions above are the compiler's input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DataMarks {
    pub events: u64,
    pub identity: u64,
    pub definitions: u64,
    pub settings: u64,
}

/// Canonical compact JSON of a validated insight. Object keys are sorted by
/// `serde_json`, so two documents that differ only in key order hash alike,
/// and `sampling.factor` is the requested factor, not the rounded slot count.
pub fn canonical_insight(insight: &Insight) -> Value {
    serde_json::to_value(insight).expect("an insight serializes")
}

/// The key for `insight` as `authority` compiled it against `marks`.
///
/// `project` is the control-plane project id, not the ClickHouse id: two
/// projects never share an entry even when their ClickHouse ids or insights
/// match. `definitions` are the versions the insight names. `marks` are the
/// project's committed data generations, so a write that moves one changes
/// the key in both the process-local map and the ClickHouse query cache.
/// `now` is the instant the attempt captured; a relative range includes that
/// exact instant, and an absolute range ignores it. `authority` is resolved
/// by the control plane for the actor who asked. Two actors in one project,
/// and one actor before and after a binding or policy change, do not share
/// an entry.
pub fn cache_key(
    insight: &Insight,
    project: Uuid,
    timezone: &str,
    definitions: &DefinitionVersions,
    authority: &crate::Authority,
    marks: DataMarks,
    now: DateTime<Utc>,
) -> CacheKey {
    let references = References::of_insight(insight).unwrap_or_default();
    let document = json!({
        "compiler": COMPILER_VERSION,
        "project": project,
        "timezone": timezone,
        "access": {
            "id": authority.id,
            "revision": authority.revision,
        },
        "marks": {
            "events": marks.events,
            "identity": marks.identity,
            "definitions": marks.definitions,
            "settings": marks.settings,
        },
        "insight": canonical_insight(insight),
        "definitions": referenced(definitions, &references),
        "now": resolved_now(insight, timezone, now),
    });
    let encoded = document.to_string();
    let digest = Sha256::digest(encoded.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let tag = format!("t{digest}");
    CacheKey { digest, tag }
}
/// An authority with no assignments, for tests that are not about access.
/// Its id is not a resolved digest: a real admission uses the authority
/// [`turmeric_control::Control::resolve_effective_access`] returns.
pub fn test_authority() -> crate::Authority {
    crate::Authority {
        id: "sha256:unrestricted".into(),
        revision: 0,
    }
}

/// Versions of the names the insight actually expands. An unused definition,
/// or a kind the insight does not name, contributes nothing.
fn referenced(definitions: &DefinitionVersions, references: &References) -> Value {
    let pick = |source: &BTreeMap<String, u64>, names: &std::collections::BTreeSet<String>| {
        names
            .iter()
            .filter_map(|name| {
                source
                    .get(name)
                    .copied()
                    .map(|version| (name.clone(), version))
            })
            .collect::<BTreeMap<_, _>>()
    };
    json!({
        "virtual_events": pick(&definitions.virtual_events, &references.virtual_events),
        "property_rules": pick(&definitions.property_rules, &references.derived),
        "lookup_tables": pick(&definitions.lookup_tables, &references.derived),
    })
}
/// The instant a relative window is keyed by: the exact `now` the compiler
/// binds. The window is `[unit start, now)`, and retention, stickiness and
/// lifecycle count intervals up to that instant, so two submissions inside
/// one unit are different results. An absolute window ignores `now`.
fn resolved_now(insight: &Insight, _timezone: &str, now: DateTime<Utc>) -> Option<i64> {
    match insight.date_range {
        DateRange::Relative { .. } => Some(now.timestamp_millis()),
        DateRange::Absolute { .. } => None,
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DateRange, Insight, InsightKind, Interval, RangeUnit, Sampling};
    use serde_json::json;

    fn project() -> Uuid {
        Uuid::nil()
    }

    fn trends(range: DateRange, factor: Option<f64>) -> Insight {
        let mut insight: Insight = serde_json::from_value(json!({
            "version": 1,
            "date_range": {"type": "absolute", "since": "2026-03-28T00:00:00Z", "until": "2026-03-31T00:00:00Z"},
            "interval": "day",
            "insight": {"kind": "trends", "series": [{"source": "event", "name": "view", "math": {"type": "total"}}], "display": "line"}
        }))
        .unwrap();
        insight.date_range = range;
        insight.interval = Interval::Day;
        if let Some(factor) = factor {
            insight.sampling = Some(Sampling { factor });
        }
        let _ = InsightKind::Trends;
        insight
    }

    fn key(insight: &Insight, now: DateTime<Utc>) -> String {
        cache_key(
            insight,
            project(),
            "UTC",
            &DefinitionVersions::default(),
            &test_authority(),
            DataMarks::default(),
            now,
        )
        .digest
    }

    #[test]
    fn key_order_does_not_change_the_digest() {
        let first = trends(
            DateRange::Absolute {
                since: "2026-03-28T00:00:00Z".into(),
                until: "2026-03-31T00:00:00Z".into(),
            },
            None,
        );
        let reordered: Insight = serde_json::from_value(json!({
            "insight": {"display": "line", "kind": "trends", "series": [{"math": {"type": "total"}, "name": "view", "source": "event"}]},
            "interval": "day",
            "date_range": {"until": "2026-03-31T00:00:00Z", "since": "2026-03-28T00:00:00Z", "type": "absolute"},
            "version": 1
        }))
        .unwrap();
        assert_eq!(key(&first, Utc::now()), key(&reordered, Utc::now()));
    }

    #[test]
    fn requested_factor_stays_in_the_key_when_slots_would_match() {
        // 0.1000004 and 0.1000006 both round to 100_000 slots, and their
        // results carry different requested_factor metadata.
        let low = trends(
            DateRange::Absolute {
                since: "2026-03-28T00:00:00Z".into(),
                until: "2026-03-31T00:00:00Z".into(),
            },
            Some(0.1000004),
        );
        let high = trends(
            DateRange::Absolute {
                since: "2026-03-28T00:00:00Z".into(),
                until: "2026-03-31T00:00:00Z".into(),
            },
            Some(0.1000006),
        );
        assert_ne!(key(&low, Utc::now()), key(&high, Utc::now()));
    }

    #[test]
    fn a_relative_window_moves_with_now() {
        let insight = trends(
            DateRange::Relative {
                count: 1,
                unit: RangeUnit::Day,
            },
            None,
        );
        let morning = DateTime::parse_from_rfc3339("2026-03-29T01:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let evening = DateTime::parse_from_rfc3339("2026-03-29T22:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_ne!(key(&insight, morning), key(&insight, evening));
    }

    #[test]
    fn an_absolute_window_ignores_now_and_projects_do_not_share() {
        let insight = trends(
            DateRange::Absolute {
                since: "2026-03-28T00:00:00Z".into(),
                until: "2026-03-31T00:00:00Z".into(),
            },
            None,
        );
        let first = DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let second = DateTime::parse_from_rfc3339("2027-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(key(&insight, first), key(&insight, second));
        let other = cache_key(
            &insight,
            Uuid::from_u128(1),
            "UTC",
            &DefinitionVersions::default(),
            &test_authority(),
            DataMarks::default(),
            first,
        );
        assert_ne!(key(&insight, first), other.digest);
    }

    #[test]
    fn a_different_authority_does_not_share_the_entry() {
        let insight = trends(
            DateRange::Absolute {
                since: "2026-03-28T00:00:00Z".into(),
                until: "2026-03-31T00:00:00Z".into(),
            },
            None,
        );
        let now = Utc::now();
        let revised = crate::Authority {
            id: test_authority().id,
            revision: test_authority().revision + 1,
        };
        let rebound = crate::Authority {
            id: "sha256:rebound".into(),
            revision: test_authority().revision,
        };
        let first = key(&insight, now);
        assert_ne!(
            first,
            cache_key(
                &insight,
                project(),
                "UTC",
                &DefinitionVersions::default(),
                &revised,
                DataMarks::default(),
                now,
            )
            .digest
        );
        assert_ne!(
            first,
            cache_key(
                &insight,
                project(),
                "UTC",
                &DefinitionVersions::default(),
                &rebound,
                DataMarks::default(),
                now,
            )
            .digest
        );
    }

    #[test]
    fn a_data_mark_change_moves_the_key() {
        let insight = trends(
            DateRange::Absolute {
                since: "2026-03-28T00:00:00Z".into(),
                until: "2026-03-31T00:00:00Z".into(),
            },
            None,
        );
        let now = Utc::now();
        let base = DataMarks::default();
        let key = |marks: DataMarks| {
            cache_key(
                &insight,
                project(),
                "UTC",
                &DefinitionVersions::default(),
                &test_authority(),
                marks,
                now,
            )
            .digest
        };
        assert_ne!(
            key(base),
            key(DataMarks {
                events: 1,
                ..base
            }),
            "a late event changes the key"
        );
        assert_ne!(
            key(base),
            key(DataMarks {
                identity: 1,
                ..base
            }),
            "a mapping write changes the key"
        );
    }

    #[test]
    fn an_unused_definition_version_does_not_change_the_key() {
        let insight = trends(
            DateRange::Absolute {
                since: "2026-03-28T00:00:00Z".into(),
                until: "2026-03-31T00:00:00Z".into(),
            },
            None,
        );
        let now = Utc::now();
        let mut versions = DefinitionVersions::default();
        versions.virtual_events.insert("unused".into(), 7);
        let with_unused = cache_key(
            &insight,
            project(),
            "UTC",
            &versions,
            &test_authority(),
            DataMarks::default(),
            now,
        );
        assert_eq!(key(&insight, now), with_unused.digest);
        versions.virtual_events.clear();
        // The insight names no virtual event, so this map is still unused.
        versions.property_rules.insert("derived".into(), 3);
        let still = cache_key(
            &insight,
            project(),
            "UTC",
            &versions,
            &test_authority(),
            DataMarks::default(),
            now,
        );
        assert_eq!(key(&insight, now), still.digest);
    }
}

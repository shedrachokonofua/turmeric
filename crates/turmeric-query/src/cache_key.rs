//! The one cache key for an insight result (spec §11).
//!
//! Every admission, hit and publication uses [`cache_key`]. A later access
//! policy extends [`AccessContext`]; it does not build a second key. The
//! digest covers the validated insight, so two sampling requests that round
//! to the same `kept_slots` stay distinct while their `requested_factor`
//! differs. A relative window resolves `now` to the start of its unit, so a
//! result is not reused after that unit moves and is not recomputed on every
//! submission inside it. An absolute window does not include `now`.

use std::collections::BTreeMap;

use chrono::{DateTime, Datelike, TimeZone, Timelike, Utc};
use chrono_tz::Tz;
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{DateRange, Insight, RangeUnit, References};

/// Bumped when a compiler change can alter a result the key would otherwise
/// treat as the same query. The stored result is the `QueryResult` JSON, so
/// this is the version a cache entry carries instead of copying one onto the
/// job row.
pub const COMPILER_VERSION: u32 = 1;

/// The access context a result was computed under.
///
/// Today every project read is unrestricted within the project: row policies
/// already confine the reader to that project, and no principal-scoped view
/// exists. [`CACHE_CONTEXT_REVISION`] moves when that changes. Items 606 and
/// 608 replace [`AccessContext::Unrestricted`] with the effective policy and
/// view identity they derive; the key function is the only place that value
/// is folded in. A caller must not pass a context the client supplied.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AccessContext {
    /// No principal restriction beyond the project. `revision` is
    /// [`CACHE_CONTEXT_REVISION`].
    Unrestricted { revision: u32 },
}

/// Revision of [`AccessContext::Unrestricted`]. A future effective-policy
/// context uses its own version and does not reuse this one.
pub const CACHE_CONTEXT_REVISION: u32 = 0;

impl AccessContext {
    /// The context every current reader has: the project, and nothing narrower.
    pub fn unrestricted() -> Self {
        Self::Unrestricted {
            revision: CACHE_CONTEXT_REVISION,
        }
    }
}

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

/// Canonical compact JSON of a validated insight. Object keys are sorted by
/// `serde_json`, so two documents that differ only in key order hash alike,
/// and `sampling.factor` is the requested factor, not the rounded slot count.
pub fn canonical_insight(insight: &Insight) -> Value {
    serde_json::to_value(insight).expect("an insight serializes")
}

/// The key for `insight` as `context` compiled it.
///
/// `project` is the control-plane project id, not the ClickHouse id: two
/// projects never share an entry even when their ClickHouse ids or insights
/// match. `definitions` are the versions the insight names. `now` is the
/// instant the attempt captured; a relative range folds it to the start of
/// its unit in `timezone`, and an absolute range ignores it.
pub fn cache_key(
    insight: &Insight,
    project: Uuid,
    timezone: &str,
    definitions: &DefinitionVersions,
    context: &AccessContext,
    now: DateTime<Utc>,
) -> CacheKey {
    let references = References::of_insight(insight).unwrap_or_default();
    let document = json!({
        "compiler": COMPILER_VERSION,
        "project": project,
        "timezone": timezone,
        "access": context,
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

/// Versions of the names the insight actually expands. An unused definition,
/// or a kind the insight does not name, contributes nothing.
fn referenced(definitions: &DefinitionVersions, references: &References) -> Value {
    let pick = |source: &BTreeMap<String, u64>, names: &std::collections::BTreeSet<String>| {
        names
            .iter()
            .filter_map(|name| definitions.get_kind(source, name).map(|version| (name, version)))
            .collect::<BTreeMap<_, _>>()
    };
    json!({
        "virtual_events": pick(&definitions.virtual_events, &references.virtual_events),
        "property_rules": pick(&definitions.property_rules, &references.derived),
        "lookup_tables": pick(&definitions.lookup_tables, &references.derived),
    })
}

impl DefinitionVersions {
    fn get_kind<'a>(
        &self,
        source: &'a BTreeMap<String, u64>,
        name: &str,
    ) -> Option<&'a u64> {
        source.get(name)
    }
}

/// The instant a relative window is keyed by: the start of its unit in the
/// project timezone. `None` for an absolute window, which does not move.
fn resolved_now(insight: &Insight, timezone: &str, now: DateTime<Utc>) -> Option<i64> {
    let DateRange::Relative { unit, .. } = insight.date_range else {
        return None;
    };
    let zone = timezone.parse::<Tz>().unwrap_or(chrono_tz::UTC);
    let local = now.with_timezone(&zone);
    let start = match unit {
        RangeUnit::Hour => local
            .timezone()
            .with_ymd_and_hms(local.year(), local.month(), local.day(), local.hour(), 0, 0)
            .single(),
        RangeUnit::Day => local
            .timezone()
            .with_ymd_and_hms(local.year(), local.month(), local.day(), 0, 0, 0)
            .single(),
        RangeUnit::Week => {
            let days = local.weekday().num_days_from_monday();
            let monday = local.date_naive() - chrono::Duration::days(i64::from(days));
            local
                .timezone()
                .with_ymd_and_hms(monday.year(), monday.month(), monday.day(), 0, 0, 0)
                .single()
        }
        RangeUnit::Month => local
            .timezone()
            .with_ymd_and_hms(local.year(), local.month(), 1, 0, 0, 0)
            .single(),
    };
    Some(start.unwrap_or(local).timestamp_millis())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DateRange, Insight, InsightKind, Interval, Sampling};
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
            &AccessContext::unrestricted(),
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
    fn a_relative_window_is_stable_inside_its_unit_and_moves_after() {
        let insight = trends(DateRange::Relative { count: 1, unit: RangeUnit::Day }, None);
        let morning = DateTime::parse_from_rfc3339("2026-03-29T01:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let evening = DateTime::parse_from_rfc3339("2026-03-29T22:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let next = DateTime::parse_from_rfc3339("2026-03-30T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(key(&insight, morning), key(&insight, evening));
        assert_ne!(key(&insight, morning), key(&insight, next));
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
            &AccessContext::unrestricted(),
            first,
        );
        assert_ne!(key(&insight, first), other.digest);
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
            &AccessContext::unrestricted(),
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
            &AccessContext::unrestricted(),
            now,
        );
        assert_eq!(key(&insight, now), still.digest);
    }
}

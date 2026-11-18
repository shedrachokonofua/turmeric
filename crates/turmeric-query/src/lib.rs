//! Insight spec v1 (spec §11, §12).
//!
//! The versioned document the UI edits, OpenTofu stores, MCP fills in, and
//! alerts and scouts evaluate. `spec/insight.schema.json` is generated from
//! these types; `cargo test -p turmeric-query insight_schema_is_current`
//! fails when the checked-in schema drifts, and `UPDATE_SPEC=1` rewrites it.
//!
//! Values in filters are data. The compiler binds all user values, including
//! formula constants and funnel step names, as typed ClickHouse named
//! parameters; formula text is parsed and never interpolated. See [`compile`]
//! and [`Compiled::execute`]. Aggregate transport disables ClickHouse's JSON
//! UInt64 quoting per execution: counts remain JSON numbers, and undefined
//! numeric aggregates, null propagation and division by zero remain JSON null.
//! A formula aligns the union of buckets and breakdown dimensions; omitted
//! counts and sums are zero. Comparison and cumulative transforms then apply
//! to those output series: the previous window is an equal-length period before
//! the selected one, and a running total restarts per series, breakdown and
//! window. Funnels group by resolved identity and compare events at whole
//! seconds, in windowFunnel's own equal-second step order. Ordered and strict
//! use `windowFunnel`; unordered matches a step prefix inside one half-open
//! conversion window. The winning attempt is located from the earliest
//! completion (ordered), the farthest attempt partition (strict), or the
//! earliest end of the maximum prefix (unordered), and a stale earlier entry
//! supplies no entry time, held value, dimension or gap boundary. An exclusion
//! drops the conversion across the winning gap it sits in. A held event
//! property must be one typed value on every matched step. Event and person
//! breakdowns attribute the entrant and fold the remainder into `other`.
//! `time_to_convert` is the per-step mean and exact inclusive median of whole
//! seconds from that attempt's entry. Virtual events, actions and derived
//! properties expand on the shared path. Person predicates use the latest
//! nonempty event profile
//! per resolved identity; both outer events and nested profile reads carry
//! the structural project guard.
//!
//! Virtual events, actions and derived properties (property rules and lookup
//! tables) resolve retroactively at query time from the ClickHouse definition
//! mirrors; see [`resolve`] and [`compile_with`]. Mirrors are eventually
//! consistent: a definition write is visible to queries after the mirror
//! worker's next poll, never read-your-writes.
//!
//! Sampling is opt-in at the shared guarded event source. Absence and
//! `sampling.factor = 1` compile the exact unsampled query and return no
//! sampling metadata. An explicit factor in `(0, 1)` keeps an actor when
//! `cityHash64(project_id, actor) % 1_000_000` is below `kept_slots`, the value
//! `round(factor × 1_000_000)` clamped to `1..=999_999` that Rust computes once
//! and binds into the same predicate and every extrapolation. Every event of a
//! kept actor is kept. `actor` is the resolved identity: the distinct id until
//! an identity merge, so a merged person stays whole across devices. Events with
//! no distinct id share the empty identity, one actor, as every person-based
//! count already treats them. Group keys are not the sample unit. Additive
//! counts (event totals, distinct persons, sums, and the actor counts of
//! funnels, retention, stickiness and lifecycle, including a negative dormant
//! count) are multiplied by `1_000_000 / kept_slots`: Trends scales them in SQL,
//! and funnel-style integer counts are scaled and rounded to the nearest integer.
//! Distinct sessions and distinct property values are unscaled lower bounds.
//! Averages, extrema, quantiles, conversion rates and conversion times stay
//! estimates computed on the sample. A formula is evaluated over its inputs as
//! returned: additive inputs are already scaled, unscaled inputs are not. The
//! result carries `sampling` with the requested factor, the effective factor
//! (`kept_slots / 1_000_000`), `kept_slots` and method `actor`; an exact result
//! omits it.

mod compile;
mod compile_common;
mod definition;
mod error;
mod filter_overlap;
mod formula;
mod insight;
mod policy;
mod policy_sql;
mod resolve;
mod sampling;
mod source;
mod validate;

pub use compile::{
    BreakdownDimension, Bucket, Compiled, CompiledFunnels, CompiledLifecycle, CompiledRetention,
    CompiledStickiness, CompiledTrends, FunnelStepResult, FunnelTiming, FunnelsResult,
    LifecycleInterval, LifecycleResult, Measured, QueryResult, RetentionCohort, RetentionResult,
    RetentionValue, SeriesResult, StickinessBucket, StickinessResult, TrendsResult, compile,
    compile_with,
};
pub use compile_common::{CompileContext, Parameter, is_lease_expired};
pub use definition::*;
pub use error::{InsightError, InsightProblem};
pub use insight::*;
pub use policy::{
    AccessSubject, Authority, ColumnSelector, EffectiveAccess, EffectivePolicy, EffectiveScope,
    KeySelector, MAX_POLICY_PREDICATES, MAX_POLICY_SELECTORS, MAX_SELECTOR_LENGTH, POLICY_VERSION,
    PolicyDocument, PolicyError, Restrictions,
};
pub use policy_sql::predicate_on;
pub use resolve::{
    Definitions, MirrorRead, References, ResolveError, compile_resolved, mirror_reads, resolve,
};
pub use sampling::SamplingEstimate;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Current insight spec version. A document with any other `version` is rejected.
pub const INSIGHT_VERSION: u32 = 1;

/// One insight: common query fields plus exactly one chart kind.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Insight {
    /// Spec version. v1 is [`INSIGHT_VERSION`].
    pub version: u32,
    /// Absolute or relative window the chart covers.
    pub date_range: DateRange,
    /// Bucket width for time series. Retention and lifecycle use it as the
    /// cohort interval; stickiness uses it as the day-or-week the user must
    /// return on.
    pub interval: Interval,
    /// Property predicates applied to every event the chart reads. Values are
    /// data, never SQL.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub filters: Vec<PropertyFilter>,
    /// Drop events from accounts the project marks as internal or test.
    #[serde(default, skip_serializing_if = "is_false")]
    pub filter_test_accounts: bool,
    /// How identified bot traffic is treated. Absent means include it.
    #[serde(default, skip_serializing_if = "BotHandling::is_include")]
    pub bots: BotHandling,
    /// Opt-in sampling. Absent means the chart reads every row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sampling: Option<Sampling>,
    /// Keep the N largest breakdown or path buckets and fold the rest into
    /// `other`. Absent means no limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<TopLimit>,
    /// The chart. Exactly one kind.
    pub insight: InsightKind,
}

fn is_false(value: &bool) -> bool {
    !value
}

/// Semantic check. Deserialization accepts any well-typed document; this
/// rejects documents whose fields cannot mean a query.
pub fn validate(insight: &Insight) -> Result<(), InsightError> {
    validate::validate(insight)
}

/// Whether one property filter is a legal comparison: operator against value
/// type, a nonempty key, and `group_type` present only for a group source.
/// Insight filters and a project's test-account filters share this check.
pub fn validate_property_filter(filter: &PropertyFilter) -> Result<(), InsightError> {
    if filter.key.trim().is_empty() {
        return Err(InsightError::FilterOperator {
            operator: filter.operator.as_str().to_owned(),
            type_name: "empty key".to_owned(),
        });
    }
    let group = filter.source == FilterSource::Group;
    if group != filter.group_type.is_some()
        || filter
            .group_type
            .as_ref()
            .is_some_and(|group_type| group_type.trim().is_empty())
    {
        return Err(InsightError::FilterOperator {
            operator: filter.operator.as_str().to_owned(),
            type_name: "group_type".to_owned(),
        });
    }
    validate::check_filter(filter)
}

/// A stored test-account list is applied to every opted-in query. The cap keeps
/// that list from growing a snapshot predicate without bound.
pub const MAX_TEST_ACCOUNT_FILTERS: usize = 8;

/// Values inside one rule. Each becomes a bound comparison.
pub const MAX_TEST_ACCOUNT_VALUES: usize = 16;

/// Whether one test-account rule can be applied to every event or person a
/// query reads. Stricter than [`validate_property_filter`]: group filters are
/// unsupported, a person-position `derived:` key is refused by the walker
/// insight filters use, and a `date_time` value must parse as RFC 3339, which
/// compilation would otherwise reject on every later query. Refusing all three
/// at write time keeps a stored rule from failing every `filter_test_accounts`
/// query.
pub fn validate_test_account_filter(filter: &PropertyFilter) -> Result<(), InsightError> {
    validate_property_filter(filter)?;
    if filter.values.len() > MAX_TEST_ACCOUNT_VALUES {
        return Err(InsightError::Unsupported {
            feature: format!("a test-account rule with more than {MAX_TEST_ACCOUNT_VALUES} values"),
        });
    }
    if filter.source == FilterSource::Group {
        return Err(InsightError::Unsupported {
            feature: "group test-account filters".to_owned(),
        });
    }
    resolve::derived_name(filter.source, &filter.key)?;
    for value in &filter.values {
        match value {
            FilterValue::DateTime(value) => {
                chrono::DateTime::parse_from_rfc3339(value).map_err(|_| {
                    InsightError::InvalidInstant {
                        value: value.clone(),
                    }
                })?;
            }
            FilterValue::String(value)
                if matches!(
                    filter.operator,
                    FilterOperator::Regex | FilterOperator::NotRegex
                ) =>
            {
                // ClickHouse `match` uses re2. A pattern it rejects fails
                // every later opted-in query, so it is refused here. Rust's
                // engine accepts a small superset of re2 syntax, so the
                // constructs it alone accepts are refused too.
                regex::Regex::new(value).map_err(|_| InsightError::Unsupported {
                    feature: format!("test-account regex `{value}`"),
                })?;
                if let Some(construct) = re2_rejects(value) {
                    return Err(InsightError::Unsupported {
                        feature: format!("test-account regex `{value}`: {construct} is not re2"),
                    });
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// The first construct in `pattern` that ClickHouse's re2 engine rejects.
///
/// Rust's engine accepts a small superset of re2 syntax. A rule saved with one
/// of these would fail every later opted-in query, so save-time validation
/// refuses them too. `None` means both engines agree the pattern is a regex.
fn re2_rejects(pattern: &str) -> Option<String> {
    let bytes = pattern.as_bytes();
    let mut index = 0;
    let mut class = false;
    while index < bytes.len() {
        let byte = bytes[index];
        if byte == b'\\' {
            // An escaped byte is never syntax; skip the pair.
            index += 2;
            continue;
        }
        if class {
            if byte == b']' {
                class = false;
            } else if index + 1 < bytes.len()
                && ((byte == b'&' && bytes[index + 1] == b'&')
                    || (byte == b'~' && bytes[index + 1] == b'~')
                    || (byte == b'-' && bytes[index + 1] == b'-'))
            {
                return Some("character-class set operations".to_owned());
            }
            index += 1;
            continue;
        }
        if byte == b'[' {
            class = true;
            index += 1;
            continue;
        }
        if byte == b'{' {
            let mut end = index + 1;
            while end < bytes.len() && (bytes[end].is_ascii_digit() || bytes[end] == b',') {
                end += 1;
            }
            if end < bytes.len()
                && bytes[end] == b'}'
                && index + 1 < end
                && bytes[index + 1].is_ascii_digit()
            {
                let counts = &pattern[index + 1..end];
                if counts
                    .split(',')
                    .filter(|part| !part.is_empty())
                    .any(|part| part.parse::<u32>().map_or(true, |count| count > 1000))
                {
                    return Some("repetition count above 1000".to_owned());
                }
                index = end + 1;
                continue;
            }
            index += 1;
            continue;
        }
        if byte == b'(' && index + 1 < bytes.len() && bytes[index + 1] == b'?' {
            let mut end = index + 2;
            let mut flags = String::new();
            while end < bytes.len() && (bytes[end].is_ascii_alphabetic() || bytes[end] == b'-') {
                flags.push(bytes[end] as char);
                end += 1;
            }
            if end < bytes.len() && matches!(bytes[end], b')' | b':') {
                if flags
                    .chars()
                    .any(|flag| !matches!(flag, 'i' | 'm' | 's' | 'U' | '-'))
                {
                    return Some(format!("inline flags `{flags}`"));
                }
                index = end + 1;
                continue;
            }
            if index + 2 < bytes.len() && bytes[index + 2] == b'<' {
                return Some("`(?<name>)` capture syntax".to_owned());
            }
            index += 2;
            continue;
        }
        index += 1;
    }
    None
}

/// Deserialize and [`validate`].
pub fn parse(bytes: &[u8]) -> Result<Insight, InsightError> {
    let insight: Insight = serde_json::from_slice(bytes)?;
    validate(&insight)?;
    Ok(insight)
}

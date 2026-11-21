//! Semantic rules a well-typed document can still violate: the version, the
//! date range against the interval, formula letters, funnel shape, retention
//! brackets, the path anchor and its cleaning aliases, sampling, the top-N
//! limit, and filter operators against the value type.

use crate::INSIGHT_VERSION;
use crate::Insight;
use crate::error::InsightError;
use crate::insight::{
    DateRange, FilterOperator, FilterValue, InsightKind, Interval, PathCleaning, PathDirection,
    PathPoint, PropertyFilter, RangeUnit, RetentionUnit,
};
use crate::re2;

/// Most buckets one chart may ask for. A minute interval across a year is a
/// refusal, not a query.
const MAX_BUCKETS: u32 = 1000;

/// Most steps one path may follow from its anchor.
const MAX_PATH_STEPS: u32 = 20;
/// Most cleaning rules, and most endpoint patterns, one path may name.
const MAX_PATH_RULES: usize = 32;
/// Most a cleaning chain may multiply a page label by, the product of its rules'
/// growth factors (see `check_cleaning`). With the cleaning input cap this bounds
/// the bytes one row's label can reach before any budget check runs.
const MAX_CLEANING_EXPANSION: u64 = 64;
/// Compiled-size cap for a cleaning regex, far above what a path rule needs.
const REGEX_SIZE_LIMIT: usize = 1 << 20;

pub(crate) fn validate(insight: &Insight) -> Result<(), InsightError> {
    if insight.version != INSIGHT_VERSION {
        return Err(InsightError::Version {
            found: insight.version,
            expected: INSIGHT_VERSION,
        });
    }
    check_range(&insight.date_range)?;
    check_interval(insight.interval, &insight.date_range)?;
    for filter in &insight.filters {
        check_filter(filter)?;
    }
    if let Some(sampling) = &insight.sampling
        && !(sampling.factor > 0.0 && sampling.factor <= 1.0)
    {
        return Err(InsightError::SamplingFactor {
            factor: format_factor(sampling.factor),
        });
    }
    if let Some(limit) = &insight.limit
        && limit.n < 1
    {
        return Err(InsightError::TopLimit { limit: limit.n });
    }
    match &insight.insight {
        InsightKind::Trends(trends) => {
            if let Some(formula) = &trends.formula {
                check_formula(formula, trends.series.len())?;
            }
        }
        InsightKind::Funnels(funnels) => {
            if funnels.steps.len() < 2 {
                return Err(InsightError::FunnelSteps {
                    found: funnels.steps.len(),
                });
            }
            for exclusion in &funnels.exclusions {
                let after = exclusion.after_step;
                if after < 1 || after as usize >= funnels.steps.len() {
                    return Err(InsightError::ExclusionStep {
                        step: after,
                        steps: funnels.steps.len(),
                    });
                }
            }
        }
        InsightKind::Retention(retention) => {
            check_brackets(&retention.brackets, retention.unit)?;
            check_retention_window(retention.unit, &insight.date_range)?;
        }
        InsightKind::Paths(paths) => {
            let anchored = match paths.direction {
                PathDirection::Forward => paths.start.is_some(),
                PathDirection::Reverse => paths.end.is_some(),
            };
            if !anchored {
                return Err(InsightError::PathAnchor);
            }
            // A point names the raw label a step has to carry. A stored label
            // past the cap is refused when a path would carry it, so a longer
            // point could never match a step: refuse it here rather than
            // compile an anchor that silently selects nothing.
            for (point, value) in [
                ("start", paths.start.as_ref()),
                ("end", paths.end.as_ref()),
            ] {
                let found = match value {
                    Some(PathPoint::Url { path } | PathPoint::Event { name: path }) => path.len(),
                    _ => 0,
                };
                if found > turmeric_protocol::MAX_PATH_LABEL_BYTES {
                    return Err(InsightError::PathPointLabel {
                        point,
                        found,
                        max: turmeric_protocol::MAX_PATH_LABEL_BYTES,
                    });
                }
            }
            if paths.max_steps == 0 || paths.max_steps > MAX_PATH_STEPS {
                return Err(InsightError::PathSteps {
                    max_steps: paths.max_steps,
                    max: MAX_PATH_STEPS,
                });
            }
            for (list, found) in [
                ("cleaning rules", paths.cleaning.len()),
                ("endpoint patterns", paths.endpoint_patterns.len()),
            ] {
                if found > MAX_PATH_RULES {
                    return Err(InsightError::PathRules {
                        list,
                        found,
                        max: MAX_PATH_RULES,
                    });
                }
            }
            let mut expansion: u64 = 1;
            for (index, rule) in paths.cleaning.iter().enumerate() {
                expansion = expansion.saturating_mul(check_cleaning(index, rule)?);
            }
            if expansion > MAX_CLEANING_EXPANSION {
                return Err(InsightError::PathExpansion {
                    expansion,
                    max: MAX_CLEANING_EXPANSION,
                });
            }
        }
        InsightKind::Stickiness(_) | InsightKind::Lifecycle(_) => {}
    }
    Ok(())
}

fn format_factor(factor: f64) -> String {
    if factor.is_finite() {
        factor.to_string()
    } else {
        "non-finite".to_owned()
    }
}

fn check_range(range: &DateRange) -> Result<(), InsightError> {
    match range {
        DateRange::Absolute { since, until } => {
            let since_at = parse_instant(since)?;
            let until_at = parse_instant(until)?;
            if until_at <= since_at {
                return Err(InsightError::DateOrder {
                    since: since.clone(),
                    until: until.clone(),
                });
            }
            Ok(())
        }
        DateRange::Relative { count, unit } if *count == 0 => Err(InsightError::EmptyRange {
            count: *count,
            unit: range_unit(*unit).to_owned(),
        }),
        _ => Ok(()),
    }
}

fn check_interval(interval: Interval, range: &DateRange) -> Result<(), InsightError> {
    let buckets = window_buckets(range, interval)?;
    if buckets > u64::from(MAX_BUCKETS) {
        return Err(InsightError::IntervalTooFine {
            interval: interval.as_str().to_owned(),
            buckets: u32::try_from(buckets).unwrap_or(u32::MAX),
            max: MAX_BUCKETS,
        });
    }
    Ok(())
}

/// A retention window yields one cohort row per unit it spans, so it is capped
/// like a chart's bucket count, in the retention's own unit. Months use the
/// same conservative 28-day count as the interval cap.
fn check_retention_window(unit: RetentionUnit, range: &DateRange) -> Result<(), InsightError> {
    let buckets = retention_window_buckets(range, unit)?;
    if buckets > u64::from(MAX_BUCKETS) {
        return Err(InsightError::RetentionWindow {
            unit: unit.as_str().to_owned(),
            buckets: u32::try_from(buckets).unwrap_or(u32::MAX),
            max: MAX_BUCKETS,
        });
    }
    Ok(())
}

/// Units a retention window spans, counted in the retention's own unit.
pub(crate) fn retention_window_buckets(
    range: &DateRange,
    unit: RetentionUnit,
) -> Result<u64, InsightError> {
    let interval = match unit {
        RetentionUnit::Day => Interval::Day,
        RetentionUnit::Week => Interval::Week,
        RetentionUnit::Month => Interval::Month,
    };
    window_buckets(range, interval)
}

fn window_buckets(range: &DateRange, interval: Interval) -> Result<u64, InsightError> {
    Ok(match range {
        DateRange::Relative { count, unit } => relative_buckets(*count, *unit, interval),
        DateRange::Absolute { since, until } => {
            let seconds = (parse_instant(until)? - parse_instant(since)?)
                .num_seconds()
                .max(0) as u64;
            absolute_buckets(seconds, interval)
        }
    })
}

fn relative_buckets(count: u32, unit: RangeUnit, interval: Interval) -> u64 {
    // Months count as 31 days, so a short month cannot sneak under the cap.
    let hours = match unit {
        RangeUnit::Hour => u64::from(count),
        RangeUnit::Day => u64::from(count) * 24,
        RangeUnit::Week => u64::from(count) * 24 * 7,
        RangeUnit::Month => u64::from(count) * 24 * 31,
    };
    match interval {
        Interval::Minute => hours * 60,
        Interval::Hour => hours,
        Interval::Day => hours.div_ceil(24),
        Interval::Week => hours.div_ceil(24 * 7),
        Interval::Month => hours.div_ceil(24 * 28),
    }
}

fn absolute_buckets(seconds: u64, interval: Interval) -> u64 {
    let size = match interval {
        Interval::Minute => 60,
        Interval::Hour => 3600,
        Interval::Day => 86_400,
        Interval::Week => 86_400 * 7,
        Interval::Month => 86_400 * 28,
    };
    seconds.div_ceil(size).max(1)
}

pub(crate) fn check_filter(filter: &PropertyFilter) -> Result<(), InsightError> {
    let op = filter.operator;
    if op.is_presence() {
        if filter.values.is_empty() {
            return Ok(());
        }
        return Err(InsightError::FilterOperator {
            operator: op.as_str().to_owned(),
            type_name: "presence".to_owned(),
        });
    }
    if filter.values.is_empty() {
        return Err(InsightError::FilterOperator {
            operator: op.as_str().to_owned(),
            type_name: "empty".to_owned(),
        });
    }
    for value in &filter.values {
        if !operator_allows(op, value) {
            return Err(InsightError::FilterOperator {
                operator: op.as_str().to_owned(),
                type_name: value.type_name().to_owned(),
            });
        }
    }
    Ok(())
}

/// Strings take equality and text operators. Numbers and instants take
/// equality and ordering. Bools take equality only. Presence operators carry
/// no value.
fn operator_allows(op: FilterOperator, value: &FilterValue) -> bool {
    match value {
        FilterValue::String(_) => !op.is_order(),
        FilterValue::Number(_) | FilterValue::DateTime(_) => !op.is_text(),
        FilterValue::Bool(_) => matches!(op, FilterOperator::Is | FilterOperator::IsNot),
    }
}

/// The shared grammar in [`crate::formula`] is the only formula syntax.
fn check_formula(formula: &str, series: usize) -> Result<(), InsightError> {
    crate::formula::parse(formula, series).map(|_| ())
}

fn check_brackets(brackets: &[u32], unit: RetentionUnit) -> Result<(), InsightError> {
    let mut previous = 0u32;
    for (index, bracket) in brackets.iter().copied().enumerate() {
        let ordered = if index == 0 {
            bracket >= 1
        } else {
            bracket > previous
        };
        if !ordered {
            return Err(InsightError::RetentionBrackets {
                unit: unit.as_str().to_owned(),
            });
        }
        previous = bracket;
    }
    Ok(())
}

/// A cleaning rule's pattern must pass the RE2 subset, and its alias must be a
/// valid RE2 rewrite whose references name the whole match or a capturing
/// group the pattern defines. Returns the rule's growth factor: the most its
/// replacement multiplies a label by, as `MAX_CLEANING_EXPANSION` bounds.
fn check_cleaning(index: usize, rule: &PathCleaning) -> Result<u64, InsightError> {
    let groups = check_path_pattern(index, &rule.pattern)?;
    let Some(references) = alias_references(&rule.alias) else {
        return Err(InsightError::PathAlias {
            index,
            alias: rule.alias.clone(),
        });
    };
    for group in &references {
        if *group > groups {
            return Err(InsightError::PathAliasGroup {
                index,
                alias: rule.alias.clone(),
                group: *group,
            });
        }
    }
    // Growth follows the replacement emitter, not the validity scan above:
    // the emitter reads `\\` as an escaped backslash and emits both bytes,
    // so `\\0` is three literal bytes with no reference, even though the
    // scanner still names group 0 after the second backslash. A reference
    // copies the whole match, so it costs a full input length per match,
    // while a literal byte costs one per replacement. A pattern whose
    // matches need m bytes makes at most len/m matches per label; one that
    // can match empty emits its literal output in every one of the len+1
    // gaps, so an n-byte label yields at most (n+1)*literals + n*(references
    // + 1) bytes. For n >= 1 that is at most n*(2*literals + references + 1).
    let (literals, references) = alias_output(&rule.alias);
    let (empty, min_match) = pattern_shape(index, &rule.pattern)?;
    let factor = if empty {
        2 * literals + references + 1
    } else {
        literals.div_ceil(min_match) + references + 1
    };
    Ok(factor.max(1))
}

/// The bytes one replacement emits, as the engine's replacement emitter reads
/// them: `\\` is an escaped backslash and emits both bytes, while `\d` names a
/// capture and copies the matched text. [`alias_references`] reads the same
/// bytes for group validity, where the scanner still names the group after
/// `\\`; only the emitter decides output size, so the two are counted apart.
fn alias_output(alias: &str) -> (u64, u64) {
    let bytes = alias.as_bytes();
    let (mut literals, mut references): (u64, u64) = (0, 0);
    let mut index = 0;
    while index < bytes.len() {
        match bytes.get(index + 1) {
            Some(b'\\') if bytes[index] == b'\\' => {
                literals += 2;
                index += 2;
                continue;
            }
            Some(b'0'..=b'9') if bytes[index] == b'\\' => {
                references += 1;
                index += 2;
                continue;
            }
            _ => {}
        }
        literals += 1;
        index += 1;
    }
    (literals, references)
}

/// Checks a cleaning pattern against the RE2 subset (`re2`), then compiles it
/// with the regex crate under a size cap. Returns the capturing-group count.
fn check_path_pattern(index: usize, pattern: &str) -> Result<u32, InsightError> {
    let invalid = |detail: String| InsightError::PathPattern {
        index,
        pattern: pattern.to_owned(),
        detail,
    };
    if pattern.is_empty() {
        return Err(invalid("the pattern is empty".into()));
    }
    let groups = re2::check(pattern).map_err(invalid)?;
    regex::RegexBuilder::new(pattern)
        .size_limit(REGEX_SIZE_LIMIT)
        .build()
        .map_err(|error| invalid(error.to_string()))?;
    Ok(groups)
}

/// Whether a cleaning pattern can match the empty string, and the least bytes
/// one of its matches needs. Both come from the pattern text under RE2's
/// reading, not from the regex crate's HIR: that HIR treats `\s`, `\d`, `\w`
/// and their capitals as Unicode, while ClickHouse's RE2 treats them as ASCII,
/// and a Unicode minimum would under-count the bytes a replacement emits.
fn pattern_shape(index: usize, pattern: &str) -> Result<(bool, u64), InsightError> {
    let invalid = |detail: String| InsightError::PathPattern {
        index,
        pattern: pattern.to_owned(),
        detail,
    };
    let tree = regex_syntax::ast::parse::Parser::new()
        .parse(pattern)
        .map_err(|error| invalid(error.to_string()))?;
    Ok(re2::match_bound(&tree))
}

/// The group numbers ClickHouse's replacement validity scanner names, or
/// `None` when the alias holds a backslash it refuses. The engine scans every
/// byte: a backslash before a digit is a substitution wherever it appears,
/// `\\` notwithstanding, so `\\1` names group 1 and `\0` the whole match. A
/// backslash before anything but a digit or another backslash, or a trailing
/// one, is refused; the engine would run those as identity escapes. This scan
/// answers group validity only; [`alias_output`] counts what the emitter
/// actually writes.
fn alias_references(alias: &str) -> Option<Vec<u32>> {
    let bytes = alias.as_bytes();
    let mut groups = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] != b'\\' {
            index += 1;
            continue;
        }
        match bytes.get(index + 1)? {
            digit @ b'0'..=b'9' => groups.push((digit - b'0') as u32),
            b'\\' => {}
            _ => return None,
        }
        index += 1;
    }
    Some(groups)
}

fn parse_instant(value: &str) -> Result<chrono::DateTime<chrono::Utc>, InsightError> {
    chrono::DateTime::parse_from_rfc3339(value)
        .map(|instant| instant.with_timezone(&chrono::Utc))
        .map_err(|_| InsightError::InvalidInstant {
            value: value.to_owned(),
        })
}

fn range_unit(unit: RangeUnit) -> &'static str {
    match unit {
        RangeUnit::Hour => "hour",
        RangeUnit::Day => "day",
        RangeUnit::Week => "week",
        RangeUnit::Month => "month",
    }
}

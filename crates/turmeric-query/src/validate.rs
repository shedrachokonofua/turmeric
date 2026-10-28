//! Semantic rules a well-typed document can still violate: the version, the
//! date range against the interval, formula letters, funnel shape, retention
//! brackets, the path anchor and its cleaning aliases, sampling, the top-N
//! limit, and filter operators against the value type.

use crate::INSIGHT_VERSION;
use crate::Insight;
use crate::error::InsightError;
use crate::insight::{
    DateRange, FilterOperator, FilterValue, InsightKind, Interval, PathCleaning, PathDirection,
    PropertyFilter, RangeUnit, RetentionUnit,
};

/// Most buckets one chart may ask for. A minute interval across a year is a
/// refusal, not a query.
const MAX_BUCKETS: u32 = 1000;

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
        }
        InsightKind::Paths(paths) => {
            let anchored = match paths.direction {
                PathDirection::Forward => paths.start.is_some(),
                PathDirection::Reverse => paths.end.is_some(),
            };
            if !anchored {
                return Err(InsightError::PathAnchor);
            }
            for (index, rule) in paths.cleaning.iter().enumerate() {
                check_cleaning(index, rule)?;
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
    let buckets = match range {
        DateRange::Relative { count, unit } => relative_buckets(*count, *unit, interval),
        DateRange::Absolute { since, until } => {
            let seconds = (parse_instant(until)? - parse_instant(since)?)
                .num_seconds()
                .max(0) as u64;
            absolute_buckets(seconds, interval)
        }
    };
    if buckets > u64::from(MAX_BUCKETS) {
        return Err(InsightError::IntervalTooFine {
            interval: interval.as_str().to_owned(),
            buckets: u32::try_from(buckets).unwrap_or(u32::MAX),
            max: MAX_BUCKETS,
        });
    }
    Ok(())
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

fn check_filter(filter: &PropertyFilter) -> Result<(), InsightError> {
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

/// Parse arithmetic syntax without evaluating it. Each token must be valid in
/// operand or operator position; parentheses contain a complete expression.
fn check_formula(formula: &str, series: usize) -> Result<(), InsightError> {
    let syntax = || InsightError::FormulaSyntax {
        formula: formula.to_owned(),
    };
    let bytes = formula.as_bytes();
    let mut i = 0;
    let mut depth = 0usize;
    let mut operand = true;
    let mut saw_series = false;
    while i < bytes.len() {
        let c = bytes[i];
        if c.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if operand {
            match c {
                b'+' | b'-' => i += 1, // Unary sign still requires an operand.
                b'(' => {
                    depth += 1;
                    i += 1;
                }
                b'A'..=b'Z' => {
                    if usize::from(c - b'A') >= series {
                        return Err(InsightError::UnknownSeries {
                            formula: formula.to_owned(),
                            letter: c as char,
                        });
                    }
                    saw_series = true;
                    operand = false;
                    i += 1;
                }
                b'0'..=b'9' | b'.' => {
                    // Decimal literal: digits, optionally followed by a dot
                    // and digits; a leading dot requires following digits.
                    while i < bytes.len() && bytes[i].is_ascii_digit() {
                        i += 1;
                    }
                    if bytes.get(i) == Some(&b'.') {
                        i += 1;
                        let fraction = i;
                        while i < bytes.len() && bytes[i].is_ascii_digit() {
                            i += 1;
                        }
                        if i == fraction {
                            return Err(syntax());
                        }
                    }
                    operand = false;
                }
                _ => return Err(syntax()),
            }
        } else {
            match c {
                b'+' | b'-' | b'*' | b'/' => {
                    operand = true;
                    i += 1;
                }
                b')' if depth > 0 => {
                    depth -= 1;
                    i += 1;
                }
                _ => return Err(syntax()),
            }
        }
    }
    if operand || depth != 0 {
        return Err(syntax());
    }
    if !saw_series {
        return Err(InsightError::FormulaWithoutSeries {
            formula: formula.to_owned(),
        });
    }
    Ok(())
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

/// `\1`..`\9` in the alias must name a capturing group the pattern defines.
/// Groups are counted as unescaped `(` that are not `(?…)`.
fn check_cleaning(index: usize, rule: &PathCleaning) -> Result<(), InsightError> {
    let groups = capturing_groups(&rule.pattern);
    for group in backreferences(&rule.alias) {
        if group == 0 || group > groups {
            return Err(InsightError::PathAliasGroup {
                index,
                alias: rule.alias.clone(),
                group,
            });
        }
    }
    Ok(())
}

fn capturing_groups(pattern: &str) -> u32 {
    let bytes = pattern.as_bytes();
    let mut groups = 0u32;
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i += 2,
            b'[' => {
                i += 1;
                if bytes.get(i) == Some(&b'^') {
                    i += 1;
                }
                if bytes.get(i) == Some(&b']') {
                    i += 1;
                }
                while i < bytes.len() && bytes[i] != b']' {
                    if bytes[i] == b'\\' {
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
                i += 1;
            }
            b'(' => {
                if bytes.get(i + 1) != Some(&b'?') {
                    groups += 1;
                }
                i += 1;
            }
            _ => i += 1,
        }
    }
    groups
}

fn backreferences(alias: &str) -> impl Iterator<Item = u32> + '_ {
    let bytes = alias.as_bytes();
    (0..bytes.len().saturating_sub(1))
        .filter(move |&i| bytes[i] == b'\\' && bytes[i + 1].is_ascii_digit())
        .map(|i| u32::from(bytes[i + 1] - b'0'))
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

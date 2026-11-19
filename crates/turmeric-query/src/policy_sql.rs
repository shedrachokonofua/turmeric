//! Shared filter-predicate SQL (spec §10, §11).
//!
//! The compiler binds filter data as typed named parameters; the restricted
//! native-read provisioner ([`crate::policy`]) binds the same validated
//! filters as escaped literals inside privileged ClickHouse DDL. Both render
//! through [`predicate_on`], so row policies and compiled queries evaluate
//! exactly the same typed, bound, null and presence semantics.
//!
//! An allowlisted raw event property reads its stored column when `stored`
//! is set. Presence, type and every non-string comparison still read the JSON
//! column, so a missing key, an explicit null, an empty string and a wrong
//! JSON type stay distinct. Person snapshots, `derived_properties` and a
//! restricted surface pass `stored = false`.

use chrono::DateTime;

use crate::InsightError;
use crate::compile_common::Parameter;
use crate::insight::{FilterOperator, FilterValue, PropertyFilter};

pub(crate) fn numeric(json: &str, key: &str) -> String {
    format!(
        "if(toString(JSONType({json}, {key})) IN ('Int64', 'UInt64', 'Double'), JSONExtract({json}, {key}, 'Nullable(Float64)'), NULL)"
    )
}

/// Renders `filter` as one self-contained boolean SQL expression reading key
/// `key` of JSON string column `json`. The caller chooses the value transport:
/// `bind` receives each typed comparison datum and returns a SQL value
/// expression of that datum's own type (a named-parameter placeholder for
/// compiled queries, an escaped literal for stored DDL). `filter` must already
/// be validated; `key` is data, never SQL text, and is transported through
/// `bind` like every other value.
///
/// Substitution happens inside [`crate::materialized`] and only for an event
/// filter: a person snapshot is aliased back to `properties`, so the column
/// name alone cannot tell the two reads apart. `source` is that filter's
/// source. `derived_properties` and every other JSON column stay on
/// `JSONExtract`.
pub fn predicate_on(
    json: &str,
    key: &str,
    filter: &PropertyFilter,
    source: crate::insight::FilterSource,
    access: crate::materialized::PropertyAccess,
    bind: &mut dyn FnMut(Parameter) -> String,
) -> Result<String, InsightError> {
    let logical = key;
    let key = bind(Parameter::String(key.to_owned()));
    let present = format!("JSONHas({json}, {key}) AND JSONType({json}, {key}) != 'Null'");
    if filter.operator.is_presence() {
        return Ok(if filter.operator == FilterOperator::IsSet {
            present
        } else {
            format!("NOT ({present})")
        });
    }
    let negative = matches!(
        filter.operator,
        FilterOperator::IsNot | FilterOperator::NotContains | FilterOperator::NotRegex
    );
    let mut comparisons = Vec::with_capacity(filter.values.len());
    for value in &filter.values {
        let (expression, datum, guard) = match value {
            FilterValue::String(value) => (
                crate::materialized::string_expr(json, logical, &key, source, access),
                Parameter::String(value.clone()),
                format!("JSONType({json}, {key}) = 'String'"),
            ),
            FilterValue::Number(value) => (
                numeric(json, &key),
                Parameter::Float64(*value),
                "1".to_owned(),
            ),
            FilterValue::Bool(value) => (
                format!("JSONExtractBool({json}, {key})"),
                Parameter::Bool(*value),
                format!("JSONType({json}, {key}) = 'Bool'"),
            ),
            FilterValue::DateTime(value) => (
                format!(
                    "parseDateTime64BestEffortOrNull({}, 3, 'UTC')",
                    crate::materialized::string_expr(json, logical, &key, source, access)
                ),
                Parameter::Int64(
                    DateTime::parse_from_rfc3339(value)
                        .map_err(|_| InsightError::InvalidInstant {
                            value: value.clone(),
                        })?
                        .timestamp_millis(),
                ),
                format!("JSONType({json}, {key}) = 'String'"),
            ),
        };
        let mut parameter = bind(datum);
        if matches!(value, FilterValue::DateTime(_)) {
            parameter = format!("fromUnixTimestamp64Milli({parameter})");
        }
        let comparison = match filter.operator {
            FilterOperator::Is | FilterOperator::IsNot => format!("{expression} = {parameter}"),
            FilterOperator::Contains | FilterOperator::NotContains => {
                format!("position({expression}, {parameter}) > 0")
            }
            FilterOperator::Regex | FilterOperator::NotRegex => {
                format!("match({expression}, {parameter})")
            }
            op => {
                let token = match op {
                    FilterOperator::Gt => ">",
                    FilterOperator::Gte => ">=",
                    FilterOperator::Lt => "<",
                    FilterOperator::Lte => "<=",
                    _ => unreachable!(),
                };
                format!("{expression} {token} {parameter}")
            }
        };
        comparisons.push(format!("ifNull(({guard}) AND ({comparison}), 0)"));
    }
    let comparisons = comparisons.join(" OR ");
    Ok(format!(
        "({present}) AND {}({comparisons})",
        if negative { "NOT " } else { "" }
    ))
}

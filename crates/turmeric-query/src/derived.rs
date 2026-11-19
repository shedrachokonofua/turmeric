//! Expansion of resolved definitions into SQL: derived event properties
//! (property rules and lookup tables) and virtual event predicates.
//!
//! Every name, key and value is a bound parameter. Only the closed
//! [`Expression`] grammar is translated, so the SQL text here is compiler-owned.
//! Derived values are materialized per event as one JSON object column,
//! `derived_properties`, so filters, breakdowns and math read them exactly as
//! they read `properties`. Null results are omitted from the object, which
//! reads as an absent property.
use chrono::DateTime;

use super::{Parameter, bind, numeric, predicates};
use crate::capability::ReadPlan;
use crate::resolve::{Definitions, References};
use crate::source::Source;
use crate::{
    Expression, FilterSource, FilterValue, InsightError, LookupTable, PropertyRule, SourceProperty,
    ValueType,
};

/// Alias of the joined latest person profile for person-sourced expressions.
const PERSON_JSON: &str = "dp_props";

enum Derived {
    Rule(PropertyRule),
    Lookup(LookupTable),
}

impl Derived {
    fn reads_person(&self) -> bool {
        match self {
            Self::Rule(rule) => expression_reads_person(&rule.expression),
            Self::Lookup(table) => table.source.source == FilterSource::Person,
        }
    }

    fn reads_event(&self) -> bool {
        match self {
            Self::Rule(rule) => expression_reads_event(&rule.expression),
            Self::Lookup(table) => table.source.source == FilterSource::Event,
        }
    }
}

fn expression_reads_person(expression: &Expression) -> bool {
    match expression {
        Expression::Literal { .. } => false,
        Expression::Property { property, .. } => property.source == FilterSource::Person,
        Expression::Lower { value } => expression_reads_person(value),
        Expression::Add { left, right } => {
            expression_reads_person(left) || expression_reads_person(right)
        }
    }
}

fn expression_reads_event(expression: &Expression) -> bool {
    match expression {
        Expression::Literal { .. } => false,
        Expression::Property { property, .. } => property.source == FilterSource::Event,
        Expression::Lower { value } => expression_reads_event(value),
        Expression::Add { left, right } => {
            expression_reads_event(left) || expression_reads_event(right)
        }
    }
}

/// The derived properties one query reads, resolved against its definitions.
pub(super) struct DerivedPlan {
    items: Vec<(String, Derived)>,
}

impl DerivedPlan {
    /// Every referenced name must resolve to exactly one live rule or lookup.
    pub(super) fn build(
        references: &References,
        definitions: &Definitions,
    ) -> Result<Self, InsightError> {
        let mut items = Vec::with_capacity(references.derived.len());
        for name in &references.derived {
            let derived = match (definitions.rule(name), definitions.lookup(name)) {
                (Some(_), Some(_)) => {
                    return Err(InsightError::AmbiguousDefinition { name: name.clone() });
                }
                (Some(rule), None) => Derived::Rule(rule.clone()),
                (None, Some(table)) => Derived::Lookup(table.clone()),
                (None, None) => {
                    return Err(InsightError::UnknownDefinition {
                        kind: "derived property".into(),
                        name: name.clone(),
                    });
                }
            };
            items.push((name.clone(), derived));
        }
        Ok(Self { items })
    }

    pub(super) fn reads_person(&self) -> bool {
        self.items.iter().any(|(_, derived)| derived.reads_person())
    }

    pub(super) fn reads_event(&self) -> bool {
        self.items.iter().any(|(_, derived)| derived.reads_event())
    }

    /// The event source the query reads. Without derived references this is
    /// the plain guarded events source. Otherwise it is events with a
    /// `derived_properties` column; person sources join the latest nonempty
    /// profile per resolved identity and lookups join `lookup_rows`, each a
    /// guarded leaf with one row per key.
    pub(super) fn source(
        &self,
        identity: &str,
        parameters: &mut Vec<(String, Parameter)>,
        sampling: Option<&crate::Sampling>,
        read: &ReadPlan<'_>,
    ) -> Result<String, InsightError> {
        let events = Source::sampled_events(sampling, identity).render(read);
        if self.items.is_empty() {
            return Ok(events);
        }
        let mut from = format!("{events} AS base");
        if self.items.iter().any(|(_, derived)| derived.reads_person()) {
            let snapshots = Source::sampled_events(sampling, identity).render(read);
            from.push_str(&format!(" LEFT JOIN (SELECT {identity} AS dp_person, argMax(person_properties, tuple(ts, uuid)) AS dp_props FROM {snapshots} WHERE person_properties != '{{}}' GROUP BY dp_person) AS dp ON {identity} = dp.dp_person"));
        }
        let mut fragments = Vec::with_capacity(self.items.len());
        for (index, (name, derived)) in self.items.iter().enumerate() {
            let name_json = format!(
                "toJSONString({})",
                bind(parameters, Parameter::String(name.clone()))
            );
            let (value, value_type) = match derived {
                Derived::Rule(rule) => {
                    let value_type = rule.expression.validate().map_err(|detail| {
                        InsightError::InvalidDefinition {
                            kind: "property-rules".into(),
                            name: name.clone(),
                            detail,
                        }
                    })?;
                    (expression(&rule.expression, parameters, read)?, value_type)
                }
                Derived::Lookup(table) => {
                    let table_name = bind(parameters, Parameter::String(name.clone()));
                    let rows = Source::lookup_rows(table_name).render(read);
                    let key = property(&table.source, ValueType::String, parameters, read)?;
                    from.push_str(&format!(" LEFT JOIN (SELECT key AS dl{index}_key, value AS dl{index}_value FROM {rows}) AS dl{index} ON ifNull({key}, '') = dl{index}.dl{index}_key"));
                    (
                        lookup_value(&format!("dl{index}_value"), table.value_type),
                        table.value_type,
                    )
                }
            };
            fragments.push(fragment(&name_json, &value, value_type));
        }
        Ok(format!(
            "(SELECT base.*, concat('{{', arrayStringConcat(arrayFilter(x -> x != '', [{}]), ','), '}}') AS derived_properties FROM {from})",
            fragments.join(", ")
        ))
    }
}

/// `"name":value` for a non-null, finite value; the empty string otherwise.
fn fragment(name_json: &str, value: &str, value_type: ValueType) -> String {
    match value_type {
        ValueType::Number => format!(
            "if(ifNull(isFinite({value}), 0), concat({name_json}, ':', toJSONString(assumeNotNull({value}))), '')"
        ),
        ValueType::Bool => format!(
            "if(isNull({value}), '', concat({name_json}, ':', if(assumeNotNull({value}), 'true', 'false')))"
        ),
        ValueType::String | ValueType::DateTime => format!(
            "if(isNull({value}), '', concat({name_json}, ':', toJSONString(assumeNotNull({value}))))"
        ),
    }
}

/// Date-times are carried as their RFC 3339 string, validated on read.
fn expression(
    expression_: &Expression,
    parameters: &mut Vec<(String, Parameter)>,
    read: &ReadPlan<'_>,
) -> Result<String, InsightError> {
    Ok(match expression_ {
        Expression::Literal { value } => match value {
            FilterValue::String(value) => bind(parameters, Parameter::String(value.clone())),
            FilterValue::Number(value) => bind(parameters, Parameter::Float64(*value)),
            FilterValue::Bool(value) => bind(parameters, Parameter::Bool(*value)),
            FilterValue::DateTime(value) => {
                DateTime::parse_from_rfc3339(value).map_err(|_| InsightError::InvalidInstant {
                    value: value.clone(),
                })?;
                bind(parameters, Parameter::String(value.clone()))
            }
        },
        Expression::Property {
            property: source,
            value_type,
        } => property(source, *value_type, parameters, read)?,
        Expression::Lower { value } => {
            format!("lowerUTF8({})", expression(value, parameters, read)?)
        }
        Expression::Add { left, right } => format!(
            "({} + {})",
            expression(left, parameters, read)?,
            expression(right, parameters, read)?
        ),
    })
}

/// A raw property read that yields null unless the JSON type matches.
fn property(
    source: &SourceProperty,
    value_type: ValueType,
    parameters: &mut Vec<(String, Parameter)>,
    read: &ReadPlan<'_>,
) -> Result<String, InsightError> {
    let json = match source.source {
        FilterSource::Event => "properties",
        FilterSource::Person => PERSON_JSON,
        FilterSource::Group => {
            return Err(super::unsupported(
                "group properties in derived expressions",
            ));
        }
    };
    let logical = &source.key;
    let key = bind(parameters, Parameter::String(source.key.clone()));

    Ok(match value_type {
        ValueType::String => format!(
            "if(JSONType({json}, {key}) = 'String', {}, NULL)",
            crate::materialized::string_expr(
                json,
                logical,
                &key,
                source.source,
                read.property_access()
            )
        ),
        ValueType::Number => numeric(json, &key),
        ValueType::Bool => {
            format!("if(JSONType({json}, {key}) = 'Bool', JSONExtractBool({json}, {key}), NULL)")
        }
        ValueType::DateTime => format!(
            "if(JSONType({json}, {key}) = 'String' AND parseDateTime64BestEffortOrNull({}, 3, 'UTC') IS NOT NULL, {}, NULL)",
            crate::materialized::string_expr(
                json,
                logical,
                &key,
                source.source,
                read.property_access()
            ),
            crate::materialized::string_expr(
                json,
                logical,
                &key,
                source.source,
                read.property_access()
            )
        ),
    })
}

/// Read a joined lookup row's tagged value. A row of another type, and an
/// unmatched join (empty default), yield null.
fn lookup_value(column: &str, value_type: ValueType) -> String {
    let tag = |tag: &str| format!("JSONExtractString({column}, 'type') = '{tag}'");
    match value_type {
        ValueType::String => format!(
            "if({} AND JSONType({column}, 'value') = 'String', JSONExtractString({column}, 'value'), NULL)",
            tag("string")
        ),
        ValueType::Number => format!(
            "if({}, {}, NULL)",
            tag("number"),
            numeric(column, "'value'")
        ),
        ValueType::Bool => format!(
            "if({} AND JSONType({column}, 'value') = 'Bool', JSONExtractBool({column}, 'value'), NULL)",
            tag("bool")
        ),
        ValueType::DateTime => format!(
            "if({} AND JSONType({column}, 'value') = 'String', JSONExtractString({column}, 'value'), NULL)",
            tag("date_time")
        ),
    }
}

/// The event predicate of a virtual event or action: an OR of matchers, each
/// the raw event name ANDed with its filters. Matchers read raw properties
/// only (enforced by definition validation), so they never need the derived
/// column.
pub(super) fn matcher_predicate(
    name: &str,
    definitions: &Definitions,
    identity: &str,
    parameters: &mut Vec<(String, Parameter)>,
    read: &ReadPlan<'_>,
) -> Result<String, InsightError> {
    let definition =
        definitions
            .virtual_event(name)
            .ok_or_else(|| InsightError::UnknownDefinition {
                kind: "virtual event".into(),
                name: name.to_owned(),
            })?;
    let mut matchers = Vec::with_capacity(definition.matchers.len());
    for matcher in &definition.matchers {
        let event = bind(parameters, Parameter::String(matcher.event.clone()));
        let filters = predicates(&matcher.filters, identity, None, read, parameters)?;
        matchers.push(format!("(event = {event}{filters})"));
    }
    Ok(format!("({})", matchers.join(" OR ")))
}

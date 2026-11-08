use chrono::DateTime;

fn numeric(json: &str, key: &str) -> String {
    format!("if(toString(JSONType({json}, {key})) IN ('Int64', 'UInt64', 'Double'), JSONExtract({json}, {key}, 'Nullable(Float64)'), NULL)")
}

fn predicates(filters: &[PropertyFilter], identity: &str, sampling: Option<&crate::Sampling>, parameters: &mut Vec<(String, Parameter)>) -> Result<String, InsightError> {
    let mut result = String::new();
    for filter in filters {
        if filter.source == FilterSource::Group {
            return Err(unsupported("group property filters"));
        }
        let mut effective = filter.clone();
        let missing_person = filter.source == FilterSource::Person && filter.operator == FilterOperator::IsNotSet;
        if missing_person {
            effective.operator = FilterOperator::IsSet;
        }
        let predicate = predicate(&effective, parameters)?;
        if filter.source == FilterSource::Person {
            // Resolve both sides so anonymous snapshots follow identity merges.
            let source = Source::sampled_events(sampling, identity).render();
            let membership = if missing_person { "NOT IN" } else { "IN" };
            result.push_str(&format!(" AND {identity} {membership} (SELECT person FROM (SELECT {identity} AS person, argMax(person_properties, tuple(ts, uuid)) AS properties FROM {source} WHERE person_properties != '{{}}' GROUP BY person) WHERE {predicate})"));
        } else {
            result.push_str(&format!(" AND ({predicate})"));
        }
    }
    Ok(result)
}

/// The JSON column and key a property key reads. `derived:<name>` selects the
/// derived column with the prefix stripped once; only event properties may.
fn property_ref(source: FilterSource, key: &str) -> Result<(&'static str, &str), InsightError> {
    Ok(match crate::resolve::derived_name(source, key)? {
        Some(name) => ("derived_properties", name),
        None => ("properties", key),
    })
}

fn predicate(filter: &PropertyFilter, parameters: &mut Vec<(String, Parameter)>) -> Result<String, InsightError> {
    let (json, name) = property_ref(filter.source, &filter.key)?;
    let key = bind(parameters, Parameter::String(name.to_owned()));
    let present = format!("JSONHas({json}, {key}) AND JSONType({json}, {key}) != 'Null'");
    if filter.operator.is_presence() {
        return Ok(if filter.operator == FilterOperator::IsSet { present } else { format!("NOT ({present})") });
    }
    let negative = matches!(filter.operator, FilterOperator::IsNot | FilterOperator::NotContains | FilterOperator::NotRegex);
    let mut comparisons = Vec::with_capacity(filter.values.len());
    for value in &filter.values {
        let (expression, datum, guard) = match value {
            FilterValue::String(value) => (
                format!("JSONExtractString({json}, {key})"), Parameter::String(value.clone()),
                format!("JSONType({json}, {key}) = 'String'")),
            FilterValue::Number(value) => (
                numeric(json, &key), Parameter::Float64(*value), "1".to_owned()),
            FilterValue::Bool(value) => (
                format!("JSONExtractBool({json}, {key})"), Parameter::Bool(*value),
                format!("JSONType({json}, {key}) = 'Bool'")),
            FilterValue::DateTime(value) => (
                format!("parseDateTime64BestEffortOrNull(JSONExtractString({json}, {key}), 3, 'UTC')"),
                Parameter::Int64(DateTime::parse_from_rfc3339(value).map_err(|_| InsightError::InvalidInstant { value: value.clone() })?.timestamp_millis()),
                format!("JSONType({json}, {key}) = 'String'")),
        };
        let mut parameter = bind(parameters, datum);
        if matches!(value, FilterValue::DateTime(_)) {
            parameter = format!("fromUnixTimestamp64Milli({parameter})");
        }
        let comparison = match filter.operator {
            FilterOperator::Is | FilterOperator::IsNot => format!("{expression} = {parameter}"),
            FilterOperator::Contains | FilterOperator::NotContains => format!("position({expression}, {parameter}) > 0"),
            FilterOperator::Regex | FilterOperator::NotRegex => format!("match({expression}, {parameter})"),
            op => {
                let token = match op {
                    FilterOperator::Gt => ">", FilterOperator::Gte => ">=",
                    FilterOperator::Lt => "<", FilterOperator::Lte => "<=",
                    _ => unreachable!(),
                };
                format!("{expression} {token} {parameter}")
            }
        };
        comparisons.push(format!("ifNull(({guard}) AND ({comparison}), 0)"));
    }
    let comparisons = comparisons.join(" OR ");
    Ok(format!("({present}) AND {}({comparisons})", if negative { "NOT " } else { "" }))
}

fn bind(parameters: &mut Vec<(String, Parameter)>, value: Parameter) -> String {
    let name = format!("p{}", parameters.len());
    let ty = match &value {
        Parameter::String(_) => "String",
        Parameter::Int64(_) => "Int64",
        Parameter::UInt32(_) => "UInt32",
        Parameter::Float64(_) => "Float64",
        Parameter::Bool(_) => "Bool",
    };
    let placeholder = format!("{{{name}:{ty}}}");
    parameters.push((name, value));
    placeholder
}

fn numeric(json: &str, key: &str) -> String {
    format!("if(toString(JSONType({json}, {key})) IN ('Int64', 'UInt64', 'Float64'), JSONExtract({json}, {key}, 'Nullable(Float64)'), NULL)")
}

fn predicates(filters: &[PropertyFilter], identity: &str, parameters: &mut Vec<(String, Parameter)>) -> Result<String, InsightError> {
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
            let source = Source::events().render();
            let membership = if missing_person { "NOT IN" } else { "IN" };
            result.push_str(&format!(" AND {identity} {membership} (SELECT person FROM (SELECT {identity} AS person, argMax(person_properties, tuple(ts, uuid)) AS properties FROM {source} WHERE person_properties != '{{}}' GROUP BY person) WHERE {predicate})"));
        } else {
            result.push_str(&format!(" AND ({predicate})"));
        }
    }
    Ok(result)
}

fn predicate(filter: &PropertyFilter, parameters: &mut Vec<(String, Parameter)>) -> Result<String, InsightError> {
    let key = bind(parameters, Parameter::String(filter.key.clone()));
    let present = format!("JSONHas(properties, {key}) AND JSONType(properties, {key}) != 'Null'");
    if filter.operator.is_presence() {
        return Ok(if filter.operator == FilterOperator::IsSet { present } else { format!("NOT ({present})") });
    }
    let negative = matches!(filter.operator, FilterOperator::IsNot | FilterOperator::NotContains | FilterOperator::NotRegex);
    let mut comparisons = Vec::with_capacity(filter.values.len());
    for value in &filter.values {
        let (expression, datum, guard) = match value {
            FilterValue::String(value) => (
                format!("JSONExtractString(properties, {key})"), Parameter::String(value.clone()),
                format!("JSONType(properties, {key}) = 'String'")),
            FilterValue::Number(value) => (
                numeric("properties", &key), Parameter::Float64(*value), "1".to_owned()),
            FilterValue::Bool(value) => (
                format!("JSONExtractBool(properties, {key})"), Parameter::Bool(*value),
                format!("JSONType(properties, {key}) = 'Bool'")),
            FilterValue::DateTime(value) => (
                format!("parseDateTime64BestEffortOrNull(JSONExtractString(properties, {key}), 3, 'UTC')"),
                Parameter::Int64(DateTime::parse_from_rfc3339(value).map_err(|_| InsightError::InvalidInstant { value: value.clone() })?.timestamp_millis()),
                format!("JSONType(properties, {key}) = 'String'")),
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

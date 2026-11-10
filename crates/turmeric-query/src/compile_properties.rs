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

/// Predicates every compiled kind applies to the events it reads, after the
/// insight's own filters. Bot handling and test-account exclusion live here so
/// a later kind inherits them instead of growing its own copy.
fn audience(insight: &Insight, test_accounts: &[PropertyFilter], identity: &str, sampling: Option<&crate::Sampling>, parameters: &mut Vec<(String, Parameter)>) -> Result<String, InsightError> {
    let mut result = String::new();
    match insight.bots {
        crate::BotHandling::Include => {}
        crate::BotHandling::Exclude => result.push_str(&format!(" AND NOT ({})", bot_predicate(parameters))),
        crate::BotHandling::Only => result.push_str(&format!(" AND ({})", bot_predicate(parameters))),
    }
    if insight.filter_test_accounts {
        let test_accounts = test_account_predicate(test_accounts, identity, sampling, parameters)?;
        result.push_str(&format!(" AND NOT ({test_accounts})"));
    }
    Ok(result)
}

/// The bot taxonomy as a ClickHouse predicate over one event row.
///
/// `$bot` is the flag ingest writes for every new row. Rows stored before that
/// flag keep only their woothee `$device_type`, and `bot` marks a crawler. The
/// stored agent is evidence only, so it is not read here. A missing property
/// is not a bot.
fn bot_predicate(parameters: &mut Vec<(String, Parameter)>) -> String {
    use turmeric_protocol::bots::{BOT_PROPERTY, DEVICE_TYPE_BOT, DEVICE_TYPE_PROPERTY};
    let bot = bind(parameters, Parameter::String(BOT_PROPERTY.to_owned()));
    let device_key = bind(parameters, Parameter::String(DEVICE_TYPE_PROPERTY.to_owned()));
    let device_bot = bind(parameters, Parameter::String(DEVICE_TYPE_BOT.to_owned()));
    let flag = format!(
        "JSONExtractBool(properties, {bot}) AND JSONType(properties, {bot}) = 'Bool'"
    );
    let device = format!("JSONExtractString(properties, {device_key}) = {device_bot}");
    format!("({flag}) OR ({device})")
}

/// OR of the project's test-account filters. An empty list matches nothing,
/// so excluding it drops no one. Person filters use the same identity-resolved
/// snapshot as insight person filters; event filters read the row.
fn test_account_predicate(filters: &[PropertyFilter], identity: &str, sampling: Option<&crate::Sampling>, parameters: &mut Vec<(String, Parameter)>) -> Result<String, InsightError> {
    if filters.is_empty() {
        return Ok("0".to_owned());
    }
    let mut parts = Vec::with_capacity(filters.len());
    // Every person rule reads the same latest snapshot. One scan serves them
    // all; a rule each would rescan the project's retained history.
    let mut person_in = Vec::new();
    let mut person_out = Vec::new();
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
            if missing_person { person_out.push(predicate); } else { person_in.push(predicate); }
        } else {
            parts.push(format!("({predicate})"));
        }
    }
    if !person_in.is_empty() || !person_out.is_empty() {
        let source = Source::sampled_events(sampling, identity).render();
        let snapshot = format!("(SELECT {identity} AS person, argMax(person_properties, tuple(ts, uuid)) AS properties FROM {source} WHERE person_properties != '{{}}' GROUP BY person)");
        if !person_in.is_empty() {
            parts.push(format!("{identity} IN (SELECT person FROM {snapshot} WHERE {})", person_in.join(" OR ")));
        }
        if !person_out.is_empty() {
            // `is_not_set` was rewritten to `is_set`, so the people missing the
            // property are everyone outside that match. Several such rules
            // combine with OR, which is the complement of ANDing the matches:
            // a person missing exactly one property must be excluded.
            parts.push(format!("{identity} NOT IN (SELECT person FROM {snapshot} WHERE {})", person_out.join(" AND ")));
        }
    }
    Ok(parts.join(" OR "))
}


fn predicates(
    filters: &[PropertyFilter],
    identity: &str,
    sampling: Option<&crate::Sampling>,
    read: &ReadPlan<'_>,
    parameters: &mut Vec<(String, Parameter)>,
) -> Result<String, InsightError> {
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
        let predicate = predicate(&effective, read, parameters)?;
        if filter.source == FilterSource::Person {
            // Resolve both sides so anonymous snapshots follow identity merges.
            let source = Source::sampled_events(sampling, identity).render(read);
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
pub(crate) fn property_ref(source: FilterSource, key: &str) -> Result<(&'static str, &str), InsightError> {
    Ok(match crate::resolve::derived_name(source, key)? {
        Some(name) => ("derived_properties", name),
        None => ("properties", key),
    })
}

fn predicate(
    filter: &PropertyFilter,
    read: &ReadPlan<'_>,
    parameters: &mut Vec<(String, Parameter)>,
) -> Result<String, InsightError> {
    let (json, name) = property_ref(filter.source, &filter.key)?;
    predicate_on(
        json,
        name,
        filter,
        filter.source,
        read.property_access(),
        &mut |value| bind(parameters, value),
    )
}

/// Predicates every compiled kind applies to the events it reads, after the
/// insight's own filters. Bot handling and test-account exclusion live here so
/// a later kind inherits them instead of growing its own copy.
fn audience(
    insight: &Insight,
    test_accounts: &[PropertyFilter],
    identity: &str,
    sampling: Option<&crate::Sampling>,
    read: &ReadPlan<'_>,
    parameters: &mut Vec<(String, Parameter)>,
) -> Result<String, InsightError> {
    let mut result = String::new();
    match insight.bots {
        crate::BotHandling::Include => {}
        crate::BotHandling::Exclude => {
            result.push_str(&format!(" AND NOT ({})", bot_predicate(parameters)));
        }
        crate::BotHandling::Only => {
            result.push_str(&format!(" AND ({})", bot_predicate(parameters)));
        }
    }
    if insight.filter_test_accounts {
        let test_accounts =
            test_account_predicate(test_accounts, identity, sampling, read, parameters)?;
        result.push_str(&format!(" AND NOT ({test_accounts})"));
    }
    Ok(result)
}

/// The bot taxonomy as a ClickHouse predicate over one event row.
///
/// Ingest writes `$bot` as a boolean for every new row from server-owned
/// inputs (a woothee crawler or a signature match) and drops the client's
/// flag, so the stored value is the server's verdict. `$device_type` is `bot`
/// for a woothee crawler, which also covers rows stored before `$bot` existed.
/// A pre-change row keeps whatever the client sent: an absent flag is not a
/// bot, and a client `$bot` cannot be told apart from a server verdict, so it
/// counts as one. A missing property is not a bot.
fn bot_predicate(parameters: &mut Vec<(String, Parameter)>) -> String {
    use turmeric_protocol::bots::{BOT_PROPERTY, DEVICE_TYPE_BOT, DEVICE_TYPE_PROPERTY};
    let bot = bind(parameters, Parameter::String(BOT_PROPERTY.to_owned()));
    let device_key = bind(parameters, Parameter::String(DEVICE_TYPE_PROPERTY.to_owned()));
    let device_bot = bind(parameters, Parameter::String(DEVICE_TYPE_BOT.to_owned()));
    let flag =
        format!("JSONType(properties, {bot}) = 'Bool' AND JSONExtractBool(properties, {bot})");
    let device = format!("JSONExtractString(properties, {device_key}) = {device_bot}");
    format!("({flag}) OR ({device})")
}

/// OR of the project's test-account filters. An empty list matches nothing,
/// so excluding it drops no one. Person filters use the same identity-resolved
/// snapshot as insight person filters; event filters read the row.
fn test_account_predicate(
    filters: &[PropertyFilter],
    identity: &str,
    sampling: Option<&crate::Sampling>,
    read: &ReadPlan<'_>,
    parameters: &mut Vec<(String, Parameter)>,
) -> Result<String, InsightError> {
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
        let predicate = predicate(&effective, read, parameters)?;
        if filter.source == FilterSource::Person {
            if missing_person { person_out.push(predicate); } else { person_in.push(predicate); }
        } else {
            parts.push(format!("({predicate})"));
        }
    }
    if !person_in.is_empty() || !person_out.is_empty() {
        let source = Source::sampled_events(sampling, identity).render(read);
        let snapshot = format!("(SELECT {identity} AS person, argMax(person_properties, tuple(ts, uuid)) AS properties FROM {source} WHERE person_properties != '{{}}' GROUP BY person)");
        // One scan per branch. `is_not_set` was rewritten to `is_set`, so a
        // rule matches the people outside its set, and several combine with
        // OR: a person missing exactly one property is a test account. Mixed
        // rules use the complement of the people who are provably not test
        // accounts (`NOT (in...) AND (out...)`), because a person with no
        // snapshot has no value and therefore matches every `is_not_set`
        // rule.
        let (membership, matched) = match (person_in.is_empty(), person_out.is_empty()) {
            (false, true) => ("IN", person_in.join(" OR ")),
            (true, false) => ("NOT IN", person_out.join(" AND ")),
            (false, false) => (
                "NOT IN",
                format!(
                    "NOT ({}) AND ({})",
                    person_in.join(" OR "),
                    person_out.join(" AND ")
                ),
            ),
            (true, true) => unreachable!("guarded by the outer condition"),
        };
        parts.push(format!(
            "{identity} {membership} (SELECT person FROM {snapshot} WHERE {matched})"
        ));
    }
    Ok(parts.join(" OR "))
}

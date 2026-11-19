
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

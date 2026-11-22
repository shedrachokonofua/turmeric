struct BreakdownQuery<'a> {
    breakdown: &'a crate::Breakdown,
    event_predicate: &'a str,
    limit: Option<&'a crate::TopLimit>,
    index: usize,
    window: u8,
    aggregation: &'a str,
    source: &'a str,
    identity: &'a str,
    sampling: Option<&'a crate::Sampling>,
    since: &'a str,
    until: &'a str,
    filters: &'a str,
    bucket: &'a str,
    leaf: &'a crate::ReadLeaf,
}

impl BreakdownQuery<'_> {
    fn render(&self, parameters: &mut Vec<(String, Parameter)>) -> Result<String, InsightError> {
        let Self {
            breakdown,
            event_predicate,
            limit,
            index,
            window,
            aggregation,
            source,
            identity,
            sampling: _,
            leaf: _,
            since,
            until,
            filters,
            bucket,
        } = self;
        let (json, key, join, source_kind) = match breakdown {
            crate::Breakdown::Event { key } => {
                let (json, key) = property_ref(FilterSource::Event, key)?;
                (json, key, String::new(), FilterSource::Event)
            }
            crate::Breakdown::Person { key } => {
                // A `derived:` key is an error here: derived properties are event properties.
                let (_, key) = property_ref(FilterSource::Person, key)?;
                let snapshots = Source::sampled_events(self.leaf, self.sampling, self.identity).render();
                ("breakdown_properties", key, format!(" AS breakdown_events LEFT JOIN (SELECT {identity} AS breakdown_person, argMax(person_properties, tuple(ts, uuid)) AS breakdown_properties FROM {snapshots} WHERE person_properties != '{{}}' GROUP BY breakdown_person) AS snapshots ON {identity} = snapshots.breakdown_person"), FilterSource::Person)
            }
            _ => unreachable!(),
        };
        let logical = key;
        let bound = bind(parameters, Parameter::String(logical.to_owned()));
        // Prefixes distinguish absent keys, JSON values (including null), and
        // the synthetic remainder without reserving a user property value.
        // Ranking reads the same window as the grouped rows, so top-N is
        // computed independently for the current and previous periods.
        let raw_value = crate::materialized::present_raw_expr(
            json,
            logical,
            &bound,
            source_kind,
            self.leaf.stored(),
        );
        let raw = format!("SELECT *, if(JSONHas({json}, {bound}), concat('v', {raw_value}), 'm') AS raw_dimension FROM {source}{join} WHERE {event_predicate} AND ts >= {since} AND ts < {until}{filters}");
        let dimension = if let Some(limit) = limit {
            let n = bind(parameters, Parameter::UInt32(limit.n));
            // Ranking uses the series math over this window. Fold original
            // rows, not aggregates: non-additive math must be recomputed.
            // ClickHouse cannot see the outer `rows` alias from this IN
            // subquery, so the guarded scan is repeated here.
            format!("if(raw_dimension IN (SELECT raw_dimension FROM ({raw}) GROUP BY raw_dimension ORDER BY {aggregation} DESC NULLS LAST, raw_dimension ASC LIMIT {n}), raw_dimension, 'o')")
        } else {
            "raw_dimension".to_owned()
        };
        Ok(format!("SELECT toUInt32({index}) AS series, toUInt8({window}) AS window, {bucket} AS bucket, ifNull(toJSONString({aggregation}), 'null') AS value, dimension FROM (SELECT *, {dimension} AS dimension FROM ({raw})) GROUP BY bucket, dimension"))
    }
}

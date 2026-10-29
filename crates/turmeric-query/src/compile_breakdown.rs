struct BreakdownQuery<'a> {
    breakdown: &'a crate::Breakdown,
    limit: Option<&'a crate::TopLimit>,
    index: usize,
    window: u8,
    aggregation: &'a str,
    source: &'a str,
    identity: &'a str,
    since: &'a str,
    until: &'a str,
    filters: &'a str,
    interval: &'a str,
    bucket: &'a str,
}

impl BreakdownQuery<'_> {
    fn render(&self, parameters: &mut Vec<(String, Parameter)>) -> String {
        let Self {
            breakdown,
            limit,
            index,
            window,
            aggregation,
            source,
            identity,
            since,
            until,
            filters,
            interval: _,
            bucket,
        } = self;
        let (json, key, join) = match breakdown {
            crate::Breakdown::Event { key } => ("properties", key, String::new()),
            crate::Breakdown::Person { key } => {
                let snapshots = Source::events().render();
                ("breakdown_properties", key, format!(" AS breakdown_events LEFT JOIN (SELECT {identity} AS breakdown_person, argMax(person_properties, tuple(ts, uuid)) AS breakdown_properties FROM {snapshots} WHERE person_properties != '{{}}' GROUP BY breakdown_person) AS snapshots ON {identity} = snapshots.breakdown_person"))
            }
            _ => unreachable!(),
        };
        let key = bind(parameters, Parameter::String(key.clone()));
        // Prefixes distinguish absent keys, JSON values (including null), and
        // the synthetic remainder without reserving a user property value.
        // Ranking reads the same window as the grouped rows, so top-N is
        // computed independently for the current and previous periods.
        let raw = format!("SELECT *, if(JSONHas({json}, {key}), concat('v', JSONExtractRaw({json}, {key})), 'm') AS raw_dimension FROM {source}{join} WHERE event = {{event_{index}:String}} AND ts >= {since} AND ts < {until}{filters}");
        let dimension = if let Some(limit) = limit {
            let n = bind(parameters, Parameter::UInt32(limit.n));
            // Ranking uses the series math over this window. Fold original
            // rows, not aggregates: non-additive math must be recomputed.
            // The raw scan is named once so ranking does not read the table again.
            format!("if(raw_dimension IN (SELECT raw_dimension FROM rows GROUP BY raw_dimension ORDER BY {aggregation} DESC NULLS LAST, raw_dimension ASC LIMIT {n}), raw_dimension, 'o')")
        } else {
            "raw_dimension".to_owned()
        };
        format!("SELECT toUInt32({index}) AS series, toUInt8({window}) AS window, {bucket} AS bucket, ifNull(toJSONString({aggregation}), 'null') AS value, dimension FROM (SELECT *, {dimension} AS dimension FROM ({raw}) AS rows) GROUP BY bucket, dimension")
    }
}

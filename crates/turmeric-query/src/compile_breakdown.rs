struct BreakdownQuery<'a> {
    breakdown: &'a crate::Breakdown,
    limit: Option<&'a crate::TopLimit>,
    index: usize,
    aggregation: &'a str,
    source: &'a str,
    identity: &'a str,
    since: &'a str,
    until: &'a str,
    filters: &'a str,
    interval: &'a str,
}

impl BreakdownQuery<'_> {
    fn render(&self, parameters: &mut Vec<(String, Parameter)>) -> String {
        let Self { breakdown, limit, index, aggregation, source, identity, since, until, filters, interval } = self;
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
        let raw = format!("SELECT *, if(JSONHas({json}, {key}), concat('v', JSONExtractRaw({json}, {key})), 'm') AS raw_dimension FROM {source}{join} WHERE event = {{event_{index}:String}} AND ts >= {since} AND ts < {until}{filters}");
        let dimension = if let Some(limit) = limit {
            let n = bind(parameters, Parameter::UInt32(limit.n));
            // Ranking uses the series math over the whole window. Fold original
            // rows, not aggregates: non-additive math must be recomputed.
            format!("if(raw_dimension IN (SELECT raw_dimension FROM ({raw}) GROUP BY raw_dimension ORDER BY {aggregation} DESC NULLS LAST, raw_dimension ASC LIMIT {n}), raw_dimension, 'o')")
        } else {
            "raw_dimension".to_owned()
        };
        format!("SELECT toUInt32({index}) AS series, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL 1 {interval}, {{timezone:String}}), 3)) AS bucket, ifNull(toJSONString({aggregation}), 'null') AS value, dimension FROM (SELECT *, {dimension} AS dimension FROM ({raw})) GROUP BY bucket, dimension")
    }
}

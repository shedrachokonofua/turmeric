SELECT '' AS dimension, toUInt32(step) AS step, count() AS persons, CAST(NULL AS Nullable(Float64)) AS average_time, CAST(NULL AS Nullable(Float64)) AS median_time
FROM (
SELECT person, max(level) AS level
FROM (
SELECT person, windowFunnel({funnel_window:UInt64})(funnel_ts, m1, m2, m3) AS level
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toDateTime(ts) AS funnel_ts, uuid, (event = {p1:String}) AS m1, (event = {p2:String}) AS m2, (event = {p3:String}) AS m3, if(m1, 1, if(m2, 2, if(m3, 3, 0))) AS step_idx, event, properties, distinct_id
FROM (SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String})
WHERE ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64}) AND ((JSONHas(properties, {p6:String}) AND JSONType(properties, {p6:String}) != 'Null') AND (ifNull((JSONType(properties, {p6:String}) = 'String') AND (JSONExtractString(properties, {p6:String}) = {p7:String}), 0))) AND dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) IN (SELECT person FROM (SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, argMax(person_properties, tuple(ts, uuid)) AS properties FROM (SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String}) WHERE person_properties != '{}' GROUP BY person) WHERE (JSONHas(properties, {p8:String}) AND JSONType(properties, {p8:String}) != 'Null') AND (ifNull((JSONType(properties, {p8:String}) = 'String') AND (JSONExtractString(properties, {p8:String}) = {p9:String}), 0)))
ORDER BY person, funnel_ts, step_idx, uuid
)
GROUP BY person
)
GROUP BY person
)
ARRAY JOIN range(1, level + 1) AS step
GROUP BY dimension, step
ORDER BY dimension, step

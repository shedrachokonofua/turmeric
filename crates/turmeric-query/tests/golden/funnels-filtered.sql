SELECT '' AS dimension, toUInt32(step) AS step, count() AS persons, CAST(NULL AS Nullable(Float64)) AS average_time, CAST(NULL AS Nullable(Float64)) AS median_time
FROM (
SELECT person, level
FROM (
WITH e AS (SELECT person, ordinal, step_ts, m1, m2, m3
FROM (
SELECT *, row_number() OVER (PARTITION BY person ORDER BY funnel_ts, step_idx, uuid) AS ordinal
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toDateTime(ts) AS funnel_ts, toUInt64(toUnixTimestamp(toDateTime(ts))) AS step_ts, uuid, (event = {p1:String}) AS m1, (event = {p2:String}) AS m2, (event = {p3:String}) AS m3, if(m1, 1, if(m2, 2, if(m3, 3, 0))) AS step_idx
FROM (SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String})
WHERE ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64}) AND ((JSONHas(properties, {p6:String}) AND JSONType(properties, {p6:String}) != 'Null') AND (ifNull((JSONType(properties, {p6:String}) = 'String') AND (JSONExtractString(properties, {p6:String}) = {p7:String}), 0))) AND dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) IN (SELECT person FROM (SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, argMax(person_properties, tuple(ts, uuid)) AS properties FROM (SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String}) WHERE person_properties != '{}' GROUP BY person) WHERE (JSONHas(properties, {p8:String}) AND JSONType(properties, {p8:String}) != 'Null') AND (ifNull((JSONType(properties, {p8:String}) = 'String') AND (JSONExtractString(properties, {p8:String}) = {p9:String}), 0)))
AND (event = {p1:String} OR event = {p2:String} OR event = {p3:String})
ORDER BY person, funnel_ts, step_idx, uuid
)
)),
l1 AS (SELECT person, ordinal, step_ts, m1, m2, m3, if(m1, step_ts, toUInt64(0)) AS e1, toUInt8(m1) AS x1, toUInt16(if(m1, 1, 0)) AS lvl FROM e),
l2a AS (SELECT person, ordinal, step_ts, m1, m2, m3, e1, x1, lvl, maxIf(ordinal, x1 = 1) OVER (PARTITION BY person ORDER BY ordinal ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS lp2, maxIf(e1, x1 = 1) OVER (PARTITION BY person ORDER BY ordinal ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS le2 FROM l1),
l2 AS (SELECT person, ordinal, step_ts, m1, m2, m3, if(m2 AND lp2 > 0 AND le2 + {funnel_window:UInt64} > step_ts, le2, toUInt64(0)) AS e2, toUInt8(m2 AND lp2 > 0 AND le2 + {funnel_window:UInt64} > step_ts) AS x2, toUInt16(if(m2 AND lp2 > 0 AND le2 + {funnel_window:UInt64} > step_ts, 2, lvl)) AS lvl FROM l2a),
l3a AS (SELECT person, ordinal, step_ts, m1, m2, m3, e2, x2, lvl, maxIf(ordinal, x2 = 1) OVER (PARTITION BY person ORDER BY ordinal ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS lp3, maxIf(e2, x2 = 1) OVER (PARTITION BY person ORDER BY ordinal ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS le3 FROM l2),
l3 AS (SELECT person, ordinal, step_ts, m1, m2, m3, if(m3 AND lp3 > 0 AND le3 + {funnel_window:UInt64} > step_ts, le3, toUInt64(0)) AS e3, toUInt8(m3 AND lp3 > 0 AND le3 + {funnel_window:UInt64} > step_ts) AS x3, toUInt16(if(m3 AND lp3 > 0 AND le3 + {funnel_window:UInt64} > step_ts, 3, lvl)) AS lvl FROM l3a)
SELECT person, max(lvl) AS level
FROM l3
GROUP BY person
)
WHERE level > 0
)
ARRAY JOIN range(1, level + 1) AS step
GROUP BY dimension, step
ORDER BY dimension, step

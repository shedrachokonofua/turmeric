SELECT '' AS dimension, toUInt32(step) AS step, count() AS persons, CAST(NULL AS Nullable(Float64)) AS average_time, CAST(NULL AS Nullable(Float64)) AS median_time
FROM (
SELECT person, toUInt8(max(if((t0 > 0 AND t0 + {funnel_window:UInt64} > step_ts + 1), 1 + if((t1 > 0 AND t1 + {funnel_window:UInt64} > step_ts + 1), 1 + if((t2 > 0 AND t2 + {funnel_window:UInt64} > step_ts + 1), 1 + 0, 0), 0), 0))) AS level
FROM (
SELECT person, step_ts, maxIf(step_ts + 1, event = {p1:String}) OVER (PARTITION BY person ORDER BY step_ts, uuid ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS t0, maxIf(step_ts + 1, event = {p2:String}) OVER (PARTITION BY person ORDER BY step_ts, uuid ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS t1, maxIf(step_ts + 1, event = {p3:String}) OVER (PARTITION BY person ORDER BY step_ts, uuid ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS t2
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toUInt64(toUnixTimestamp(toDateTime(ts))) AS step_ts, uuid, event, properties, distinct_id, prop_current_url, prop_pathname, prop_host, prop_event_type
FROM (SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String})
WHERE ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64}) AND (event = {p1:String} OR event = {p2:String} OR event = {p3:String})
)
)
GROUP BY person
)
ARRAY JOIN range(1, level + 1) AS step
GROUP BY dimension, step
ORDER BY dimension, step

SELECT '' AS dimension, toUInt32(step) AS step, count() AS persons, CAST(NULL AS Nullable(Float64)) AS average_time, CAST(NULL AS Nullable(Float64)) AS median_time
FROM (
SELECT person, max(level) AS level
FROM (
SELECT person, windowFunnel({funnel_window:UInt64}, 'strict_order', 'strict_deduplication')(funnel_ts, m1, m2, m3) AS level
FROM (
SELECT *, sum(m1) OVER (PARTITION BY person ORDER BY funnel_ts, step_idx, uuid ROWS UNBOUNDED PRECEDING) AS attempt
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toDateTime(ts) AS funnel_ts, uuid, (event = {p1:String}) AS m1, (event = {p2:String}) AS m2, (event = {p3:String}) AS m3, if(m1, 1, if(m2, 2, if(m3, 3, 0))) AS step_idx, event, properties, distinct_id
FROM (SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String})
WHERE ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64})
ORDER BY person, funnel_ts, step_idx, uuid
)
)
GROUP BY person, attempt
)
GROUP BY person
)
ARRAY JOIN range(1, level + 1) AS step
GROUP BY dimension, step
ORDER BY dimension, step

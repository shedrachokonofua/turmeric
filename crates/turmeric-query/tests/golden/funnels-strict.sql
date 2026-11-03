SELECT '' AS dimension, toUInt32(step) AS step, count() AS persons, CAST(NULL AS Nullable(Float64)) AS average_time, CAST(NULL AS Nullable(Float64)) AS median_time
FROM (
SELECT person, max(level) AS level
FROM (
SELECT person, windowFunnel({funnel_window:UInt64}, 'strict_order', 'strict_deduplication')(funnel_ts, event = {p1:String}, event = {p2:String}, event = {p3:String}) AS level
FROM (
SELECT *, sum(event = {p1:String}) OVER (PARTITION BY person ORDER BY funnel_ts, uuid ROWS UNBOUNDED PRECEDING) AS attempt
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toDateTime(ts) AS funnel_ts, uuid, event, properties, distinct_id
FROM (SELECT * FROM turmeric.events WHERE project_id = {project:String})
WHERE ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64})
ORDER BY person, funnel_ts, uuid
)
)
GROUP BY person, attempt
)
GROUP BY person
)
ARRAY JOIN range(1, level + 1) AS step
GROUP BY dimension, step
ORDER BY dimension, step

SELECT toUInt32(step) AS step, count() AS persons
FROM (
SELECT person, max(level) AS level
FROM (
SELECT person, windowFunnel({funnel_window:UInt64}, 'strict_order', 'strict_deduplication')(funnel_ts, event = {step_0:String}, event = {step_1:String}, event = {step_2:String}) AS level
FROM (
SELECT *, sum(event = {step_0:String}) OVER (PARTITION BY person ORDER BY funnel_ts, uuid ROWS UNBOUNDED PRECEDING) AS attempt
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toDateTime(ts) AS funnel_ts, uuid, event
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
GROUP BY step
ORDER BY step

SELECT toUInt32(step) AS step, count() AS persons
FROM (
SELECT person, toUInt8(max(if((t0 > 0 AND t0 + {funnel_window:UInt64} > step_ts + 1), 1 + if((t1 > 0 AND t1 + {funnel_window:UInt64} > step_ts + 1), 1 + if((t2 > 0 AND t2 + {funnel_window:UInt64} > step_ts + 1), 1 + 0, 0), 0), 0))) AS level
FROM (
SELECT person, step_ts, maxIf(step_ts + 1, event = {step_0:String}) OVER (PARTITION BY person ORDER BY step_ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS t0, maxIf(step_ts + 1, event = {step_1:String}) OVER (PARTITION BY person ORDER BY step_ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS t1, maxIf(step_ts + 1, event = {step_2:String}) OVER (PARTITION BY person ORDER BY step_ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS t2
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toUInt64(toUnixTimestamp(toDateTime(ts))) AS step_ts, event
FROM (SELECT * FROM turmeric.events WHERE project_id = {project:String})
WHERE ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64}) AND (event = {step_0:String} OR event = {step_1:String} OR event = {step_2:String})
)
)
GROUP BY person
)
ARRAY JOIN range(1, level + 1) AS step
GROUP BY step
ORDER BY step

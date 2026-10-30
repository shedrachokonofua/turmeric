SELECT toUInt32(step) AS step, count() AS persons
FROM (
SELECT person, toUInt8(max(if(b0 = 0, 0, 1 + if(b1 = 0, 0, 1 + b2)))) AS level
FROM (
SELECT person, candidate, t0, t1, t2, arrayExists(x -> x >= candidate AND x < candidate + {funnel_window:UInt64}, t0) AS b0, arrayExists(x -> x >= candidate AND x < candidate + {funnel_window:UInt64}, t1) AS b1, arrayExists(x -> x >= candidate AND x < candidate + {funnel_window:UInt64}, t2) AS b2
FROM (
SELECT person, t0, t1, t2, arrayConcat(t0, t1, t2) AS candidates
FROM (
SELECT person, arraySort(groupArrayIf(step_ts, event = {step_0:String})) AS t0, arraySort(groupArrayIf(step_ts, event = {step_1:String})) AS t1, arraySort(groupArrayIf(step_ts, event = {step_2:String})) AS t2
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toUnixTimestamp(toDateTime(ts)) AS step_ts, event
FROM (SELECT * FROM turmeric.events WHERE project_id = {project:String})
WHERE ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64})
)
GROUP BY person
)
)
ARRAY JOIN candidates AS candidate
)
GROUP BY person
)
ARRAY JOIN range(1, level + 1) AS step
GROUP BY step
ORDER BY step

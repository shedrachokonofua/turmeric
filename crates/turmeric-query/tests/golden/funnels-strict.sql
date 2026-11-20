SELECT '' AS dimension, toUInt32(step) AS step, count() AS persons, CAST(NULL AS Nullable(Float64)) AS average_time, CAST(NULL AS Nullable(Float64)) AS median_time
FROM (
SELECT person, level
FROM (
SELECT person, max(level_row) AS level
FROM (
SELECT *, if(c3 = 1, toUInt8(3), if(c2 = 1, toUInt8(2), if(c1 = 1, toUInt8(1), toUInt8(0)))) AS level_row, if(level_row = 0, toUInt64(0), arrayElement([t0, t1, t2], level_row)) AS entry_row
FROM (
SELECT *,
lagInFrame(step_ts, 0) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t0,
lagInFrame(step_ts, 1) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t1,
lagInFrame(step_ts, 2) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t2,
if(m1, toUInt8(1), toUInt8(0)) AS c1,
if(lagInFrame(m1, 1) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) = 1 AND m2 = 1 AND step_ts < lagInFrame(step_ts, 1) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) + {funnel_window:UInt64} + 1, toUInt8(1), toUInt8(0)) AS c2,
if(lagInFrame(m1, 2) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) = 1 AND lagInFrame(m2, 1) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) = 1 AND m3 = 1 AND step_ts < lagInFrame(step_ts, 2) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) + {funnel_window:UInt64} + 1, toUInt8(1), toUInt8(0)) AS c3
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, step_idx, row_number() OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pos
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toUInt64(toUnixTimestamp(toDateTime(ts))) AS step_ts, uuid, (event = {p1:String}) AS m1, (event = {p2:String}) AS m2, (event = {p3:String}) AS m3, if(m1, 1, if(m2, 2, if(m3, 3, 0))) AS step_idx
FROM (SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String})
WHERE ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64})
ORDER BY person, step_ts, step_idx, uuid
)
)
)
)
GROUP BY person
)
WHERE level > 0
)
ARRAY JOIN range(1, level + 1) AS step
GROUP BY dimension, step
ORDER BY dimension, step

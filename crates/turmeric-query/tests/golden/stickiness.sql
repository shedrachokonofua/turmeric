WITH toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(fromUnixTimestamp64Milli({since:Int64}), INTERVAL 1 WEEK, {timezone:String}), 3)) AS window_start
SELECT periods, persons, toUInt32(dateDiff('WEEK', toDateTime(fromUnixTimestamp64Milli(window_start)), toDateTime(fromUnixTimestamp64Milli({until:Int64}))) + 1) AS intervals FROM (
SELECT periods, count() AS persons
FROM (
SELECT person, uniqExact(interval_of) AS periods
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL 1 WEEK, {timezone:String}), 3)) AS interval_of
FROM (SELECT * FROM turmeric.events WHERE project_id = {project:String})
WHERE event = {p4:String} AND ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64})
)
GROUP BY person
)
GROUP BY periods
)
ORDER BY periods

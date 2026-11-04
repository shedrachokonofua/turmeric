WITH toStartOfInterval(toDateTime64(fromUnixTimestamp64Milli(toUnixTimestamp64Milli(fromUnixTimestamp64Milli(toUnixTimestamp64Milli(fromUnixTimestamp64Milli({until:Int64})) - 1)) + timeZoneOffset(toDateTime(fromUnixTimestamp64Milli(toUnixTimestamp64Milli(fromUnixTimestamp64Milli({until:Int64})) - 1), {timezone:String})) * 1000), 3, 'UTC'), INTERVAL 1 WEEK) AS last_bucket
SELECT toUnixTimestamp64Milli(toDateTime64(toDateTime(toString(toDateTime(cohort, 'UTC')), {timezone:String}), 3)) AS start_ms, count() AS size, arrayMap(i -> toUInt32(i), range(toUInt32(0), toUInt32(64))) AS offsets, sumForEach(arrayMap(offset -> toUInt64(offset = 0 OR has(returned, toInt64(offset))), range(toUInt32(0), toUInt32(64)))) AS counts, toUInt32(greatest(dateDiff('WEEK', cohort, last_bucket, 'UTC'), 0)) AS horizon
FROM (
SELECT starts.cohort AS cohort, arrayFilter(x -> x > 0 AND x <= 63, arrayMap(u -> dateDiff('WEEK', cohort, u, 'UTC'), returns.units)) AS returned
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toStartOfInterval(toDateTime64(fromUnixTimestamp64Milli(toUnixTimestamp64Milli(ts) + timeZoneOffset(toDateTime(ts, {timezone:String})) * 1000), 3, 'UTC'), INTERVAL 1 WEEK) AS cohort
FROM (SELECT * FROM turmeric.events WHERE project_id = {project:String})
WHERE event = {p4:String} AND ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64})
GROUP BY person, cohort
) AS starts
LEFT JOIN (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, groupUniqArray(toStartOfInterval(toDateTime64(fromUnixTimestamp64Milli(toUnixTimestamp64Milli(ts) + timeZoneOffset(toDateTime(ts, {timezone:String})) * 1000), 3, 'UTC'), INTERVAL 1 WEEK)) AS units
FROM (SELECT * FROM turmeric.events WHERE project_id = {project:String})
WHERE event = {p5:String} AND ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64})
GROUP BY person
) AS returns ON returns.person = starts.person
)
GROUP BY cohort
ORDER BY cohort

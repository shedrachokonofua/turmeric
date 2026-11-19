WITH toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(fromUnixTimestamp64Milli(toUnixTimestamp64Milli(toDateTime64(fromUnixTimestamp64Milli({until:Int64}), 3, {timezone:String})) - 1), INTERVAL 1 WEEK, {timezone:String}), 3, {timezone:String})) AS last_bucket
SELECT cohort AS start_ms, count() AS size, arrayMap(i -> toUInt32(i), range(toUInt32(0), toUInt32(64))) AS offsets, sumForEach(arrayMap(offset -> toUInt64(offset = 0 OR has(returned, toInt64(offset))), range(toUInt32(0), toUInt32(64)))) AS counts, toUInt32(greatest(dateDiff('WEEK', fromUnixTimestamp64Milli(cohort), fromUnixTimestamp64Milli(last_bucket), {timezone:String}), 0)) AS horizon
FROM (
SELECT starts.cohort AS cohort, arrayFilter(x -> x > 0 AND x <= 63, arrayMap(u -> dateDiff('WEEK', fromUnixTimestamp64Milli(cohort), fromUnixTimestamp64Milli(u), {timezone:String}), returns.units)) AS returned
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL 1 WEEK, {timezone:String}), 3, {timezone:String})) AS cohort
FROM (SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String})
WHERE event = {p4:String} AND ts >= toDateTime64(fromUnixTimestamp64Milli({since:Int64}), 3, {timezone:String}) AND ts < toDateTime64(fromUnixTimestamp64Milli({until:Int64}), 3, {timezone:String})
GROUP BY person, cohort
) AS starts
LEFT JOIN (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, groupUniqArray(toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL 1 WEEK, {timezone:String}), 3, {timezone:String}))) AS units
FROM (SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String})
WHERE event = {p5:String} AND ts >= toDateTime64(fromUnixTimestamp64Milli({since:Int64}), 3, {timezone:String}) AND ts < toDateTime64(fromUnixTimestamp64Milli({until:Int64}), 3, {timezone:String})
GROUP BY person
) AS returns ON returns.person = starts.person
)
GROUP BY cohort
ORDER BY cohort

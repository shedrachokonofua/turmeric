SELECT cohort, count() AS size, arrayMap(i -> toUInt32(i), range(toUInt32(0), toUInt32(64))) AS offsets, sumForEach(arrayMap(offset -> toUInt64(offset = 0 OR has(returned, toInt64(offset))), range(toUInt32(0), toUInt32(64)))) AS counts, toUInt32(greatest(dateDiff('WEEK', toDateTime(fromUnixTimestamp64Milli(cohort)), toDateTime(fromUnixTimestamp64Milli({until:Int64}))), 0)) AS horizon
FROM (
SELECT person, cohort, arraySort(arrayFilter(x -> x > 0, arrayMap(ts -> dateDiff('WEEK', toDateTime(fromUnixTimestamp64Milli(cohort)), toDateTime(ts)), groupArrayIf(ts, captured_returning)))) AS returned
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL 1 WEEK, {timezone:String}), 3)) AS cohort, min(ts) AS start_ts
FROM (SELECT * FROM turmeric.events WHERE project_id = {project:String})
WHERE event = {p4:String} AND ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64})
GROUP BY person, cohort
) AS starts
INNER JOIN (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, ts, toUInt8(event = {p5:String}) AS captured_returning
FROM (SELECT * FROM turmeric.events WHERE project_id = {project:String})
WHERE ((event = {p4:String}) OR (event = {p5:String})) AND ts >= fromUnixTimestamp64Milli({since:Int64})
) AS events ON events.person = starts.person AND events.ts >= starts.start_ts
GROUP BY person, cohort) AS returns
GROUP BY cohort
ORDER BY cohort

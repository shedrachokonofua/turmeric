WITH toStartOfInterval(toDateTime64(fromUnixTimestamp64Milli(toUnixTimestamp64Milli(fromUnixTimestamp64Milli({since:Int64})) + timeZoneOffset(toDateTime(fromUnixTimestamp64Milli({since:Int64}), {timezone:String})) * 1000), 3, 'UTC'), INTERVAL 1 WEEK) AS window_start, toStartOfInterval(toDateTime64(fromUnixTimestamp64Milli(toUnixTimestamp64Milli(fromUnixTimestamp64Milli(toUnixTimestamp64Milli(fromUnixTimestamp64Milli({until:Int64})) - 1)) + timeZoneOffset(toDateTime(fromUnixTimestamp64Milli(toUnixTimestamp64Milli(fromUnixTimestamp64Milli({until:Int64})) - 1), {timezone:String})) * 1000), 3, 'UTC'), INTERVAL 1 WEEK) AS last_bucket
SELECT toUnixTimestamp64Milli(toDateTime64(toDateTime(toString(toDateTime(series.bucket, 'UTC')), {timezone:String}), 3)) AS start_ms, counts.new AS new, counts.returning AS returning, counts.resurrecting AS resurrecting, counts.dormant AS dormant
FROM (
SELECT arrayJoin(arrayMap(i -> addWeeks(window_start, toInt64(i)), range(toUInt64(dateDiff('WEEK', window_start, last_bucket, 'UTC') + 1)))) AS bucket
) AS series
LEFT JOIN (
SELECT change.1 AS bucket, toInt64(countIf(change.2 = 'new')) AS new, toInt64(countIf(change.2 = 'returning')) AS returning, toInt64(countIf(change.2 = 'resurrecting')) AS resurrecting, -toInt64(countIf(change.2 = 'dormant')) AS dormant
FROM (
SELECT arrayJoin(arrayConcat(arrayMap(b -> (b, multiIf(b = first_bucket, 'new', if(addWeeks(b, -1) < window_start, has(seen, addWeeks(b, -1)), has(active, addWeeks(b, -1))), 'returning', 'resurrecting')), active), arrayMap(p -> (addWeeks(p, 1), 'dormant'), arrayFilter(p -> addWeeks(p, 1) <= last_bucket AND NOT has(active, addWeeks(p, 1)), arrayConcat(active, arrayFilter(q -> q = addWeeks(window_start, -1), seen)))))) AS change
FROM (
SELECT person, min(bucket) AS first_bucket, groupUniqArray(bucket) AS seen, groupUniqArrayIf(bucket, ts >= fromUnixTimestamp64Milli({since:Int64})) AS active
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toStartOfInterval(toDateTime64(fromUnixTimestamp64Milli(toUnixTimestamp64Milli(ts) + timeZoneOffset(toDateTime(ts, {timezone:String})) * 1000), 3, 'UTC'), INTERVAL 1 WEEK) AS bucket, ts
FROM (SELECT * FROM turmeric.events WHERE project_id = {project:String})
WHERE event = {p4:String} AND ts < fromUnixTimestamp64Milli({until:Int64})
)
GROUP BY person
)
)
GROUP BY bucket
) AS counts ON counts.bucket = series.bucket
ORDER BY start_ms

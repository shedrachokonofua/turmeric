WITH toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(toDateTime64(fromUnixTimestamp64Milli({since:Int64}), 3, {timezone:String}), INTERVAL 1 WEEK, {timezone:String}), 3, {timezone:String})) AS window_start, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(fromUnixTimestamp64Milli(toUnixTimestamp64Milli(toDateTime64(fromUnixTimestamp64Milli({until:Int64}), 3, {timezone:String})) - 1), INTERVAL 1 WEEK, {timezone:String}), 3, {timezone:String})) AS last_bucket
SELECT series.bucket AS start_ms, counts.new AS new, counts.returning AS returning, counts.resurrecting AS resurrecting, counts.dormant AS dormant
FROM (
SELECT arrayJoin(arrayMap(i -> toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(addHours(toDateTime64(addWeeks(toDate(toTimeZone(fromUnixTimestamp64Milli(window_start), {timezone:String})), toInt64(i)), 3, {timezone:String}), 12), INTERVAL 1 WEEK, {timezone:String}), 3, {timezone:String})), range(toUInt64(dateDiff('WEEK', fromUnixTimestamp64Milli(window_start), fromUnixTimestamp64Milli(last_bucket), {timezone:String}) + 1)))) AS bucket
) AS series
LEFT JOIN (
SELECT change.1 AS bucket, toInt64(countIf(change.2 = 'new')) AS new, toInt64(countIf(change.2 = 'returning')) AS returning, toInt64(countIf(change.2 = 'resurrecting')) AS resurrecting, -toInt64(countIf(change.2 = 'dormant')) AS dormant
FROM (
SELECT arrayJoin(arrayConcat(arrayMap(b -> (b, multiIf(b = first_bucket, 'new', if(toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(addHours(toDateTime64(addWeeks(toDate(toTimeZone(fromUnixTimestamp64Milli(b), {timezone:String})), -1), 3, {timezone:String}), 12), INTERVAL 1 WEEK, {timezone:String}), 3, {timezone:String})) < window_start, has(seen, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(addHours(toDateTime64(addWeeks(toDate(toTimeZone(fromUnixTimestamp64Milli(b), {timezone:String})), -1), 3, {timezone:String}), 12), INTERVAL 1 WEEK, {timezone:String}), 3, {timezone:String}))), has(active, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(addHours(toDateTime64(addWeeks(toDate(toTimeZone(fromUnixTimestamp64Milli(b), {timezone:String})), -1), 3, {timezone:String}), 12), INTERVAL 1 WEEK, {timezone:String}), 3, {timezone:String})))), 'returning', 'resurrecting')), active), arrayMap(p -> (toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(addHours(toDateTime64(addWeeks(toDate(toTimeZone(fromUnixTimestamp64Milli(p), {timezone:String})), 1), 3, {timezone:String}), 12), INTERVAL 1 WEEK, {timezone:String}), 3, {timezone:String})), 'dormant'), arrayFilter(p -> toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(addHours(toDateTime64(addWeeks(toDate(toTimeZone(fromUnixTimestamp64Milli(p), {timezone:String})), 1), 3, {timezone:String}), 12), INTERVAL 1 WEEK, {timezone:String}), 3, {timezone:String})) <= last_bucket AND NOT has(active, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(addHours(toDateTime64(addWeeks(toDate(toTimeZone(fromUnixTimestamp64Milli(p), {timezone:String})), 1), 3, {timezone:String}), 12), INTERVAL 1 WEEK, {timezone:String}), 3, {timezone:String}))), arrayConcat(active, arrayFilter(q -> q = toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(addHours(toDateTime64(addWeeks(toDate(toTimeZone(fromUnixTimestamp64Milli(window_start), {timezone:String})), -1), 3, {timezone:String}), 12), INTERVAL 1 WEEK, {timezone:String}), 3, {timezone:String})), seen)))))) AS change
FROM (
SELECT person, min(bucket) AS first_bucket, groupUniqArray(bucket) AS seen, groupUniqArrayIf(bucket, ts >= toDateTime64(fromUnixTimestamp64Milli({since:Int64}), 3, {timezone:String})) AS active
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL 1 WEEK, {timezone:String}), 3, {timezone:String})) AS bucket, ts
FROM (SELECT * FROM turmeric.events WHERE project_id = {project:String})
WHERE event = {p4:String} AND ts < toDateTime64(fromUnixTimestamp64Milli({until:Int64}), 3, {timezone:String})
)
GROUP BY person
)
)
GROUP BY bucket
) AS counts ON counts.bucket = series.bucket
ORDER BY start_ms

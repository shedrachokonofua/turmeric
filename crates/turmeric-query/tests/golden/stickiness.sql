WITH toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(toDateTime64(fromUnixTimestamp64Milli({since:Int64}), 3, {timezone:String}), INTERVAL 1 WEEK, {timezone:String}), 3, {timezone:String})) AS first_bucket, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(fromUnixTimestamp64Milli(toUnixTimestamp64Milli(toDateTime64(fromUnixTimestamp64Milli({until:Int64}), 3, {timezone:String})) - 1), INTERVAL 1 WEEK, {timezone:String}), 3, {timezone:String})) AS last_bucket
SELECT toUInt32(dateDiff('WEEK', fromUnixTimestamp64Milli(first_bucket), fromUnixTimestamp64Milli(last_bucket), {timezone:String}) + 1) AS intervals, arrayMap(pair -> pair.1, pairs) AS periods, arrayMap(pair -> pair.2, pairs) AS persons
FROM (
SELECT arraySort(pair -> pair.1, arrayZip(groupArray(periods), groupArray(persons))) AS pairs
FROM (
SELECT periods, count() AS persons
FROM (
SELECT person, uniqExactIf(bucket, bucket >= first_bucket AND bucket <= last_bucket) AS periods
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL 1 WEEK, {timezone:String}), 3, {timezone:String})) AS bucket
FROM (SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String})
WHERE event = {p4:String} AND ts >= toDateTime64(fromUnixTimestamp64Milli({since:Int64}), 3, {timezone:String}) AND ts < toDateTime64(fromUnixTimestamp64Milli({until:Int64}), 3, {timezone:String})
)
GROUP BY person
)
WHERE periods > 0
GROUP BY periods
)
)

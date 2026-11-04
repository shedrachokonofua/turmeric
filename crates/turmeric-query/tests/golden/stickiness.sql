WITH toStartOfInterval(toDateTime64(fromUnixTimestamp64Milli(toUnixTimestamp64Milli(fromUnixTimestamp64Milli({since:Int64})) + timeZoneOffset(toDateTime(fromUnixTimestamp64Milli({since:Int64}), {timezone:String})) * 1000), 3, 'UTC'), INTERVAL 1 WEEK) AS first_bucket, toStartOfInterval(toDateTime64(fromUnixTimestamp64Milli(toUnixTimestamp64Milli(fromUnixTimestamp64Milli(toUnixTimestamp64Milli(fromUnixTimestamp64Milli({until:Int64})) - 1)) + timeZoneOffset(toDateTime(fromUnixTimestamp64Milli(toUnixTimestamp64Milli(fromUnixTimestamp64Milli({until:Int64})) - 1), {timezone:String})) * 1000), 3, 'UTC'), INTERVAL 1 WEEK) AS last_bucket
SELECT toUInt32(dateDiff('WEEK', first_bucket, last_bucket, 'UTC') + 1) AS intervals, arrayMap(pair -> pair.1, pairs) AS periods, arrayMap(pair -> pair.2, pairs) AS persons
FROM (
SELECT arraySort(pair -> pair.1, arrayZip(groupArray(periods), groupArray(persons))) AS pairs
FROM (
SELECT periods, count() AS persons
FROM (
SELECT person, uniqExactIf(bucket, bucket >= first_bucket AND bucket <= last_bucket) AS periods
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toStartOfInterval(toDateTime64(fromUnixTimestamp64Milli(toUnixTimestamp64Milli(ts) + timeZoneOffset(toDateTime(ts, {timezone:String})) * 1000), 3, 'UTC'), INTERVAL 1 WEEK) AS bucket
FROM (SELECT * FROM turmeric.events WHERE project_id = {project:String})
WHERE event = {p4:String} AND ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64})
)
GROUP BY person
)
WHERE periods > 0
GROUP BY periods
)
)

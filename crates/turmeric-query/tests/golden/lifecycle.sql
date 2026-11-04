WITH toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(fromUnixTimestamp64Milli({since:Int64}), INTERVAL 1 WEEK, {timezone:String}), 3)) AS window_start
SELECT bucket, toInt64(countIf(status = 'new')) AS new, toInt64(countIf(status = 'returning')) AS returning, toInt64(countIf(status = 'resurrecting')) AS resurrecting, -toInt64(countIf(status = 'dormant')) AS dormant
FROM (
SELECT person, bucket, multiIf(bucket = first_bucket, 'new', has(seen, prev), 'returning', 'resurrecting') AS status
FROM (
SELECT person, bucket, toUnixTimestamp64Milli(toDateTime64(fromUnixTimestamp64Milli(bucket) - INTERVAL 1 WEEK, 3)) AS prev
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL 1 WEEK, {timezone:String}), 3)) AS bucket
FROM (SELECT * FROM turmeric.events WHERE project_id = {project:String})
WHERE event = {p4:String} AND ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64})
)
GROUP BY person, bucket
) AS active
INNER JOIN (
SELECT person, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(first_ts, INTERVAL 1 WEEK, {timezone:String}), 3)) AS first_bucket, groupArray(bucket) AS seen
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL 1 WEEK, {timezone:String}), 3)) AS bucket, min(ts) OVER (PARTITION BY dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id)) AS first_ts
FROM (SELECT * FROM turmeric.events WHERE project_id = {project:String})
WHERE event = {p4:String} AND ts < fromUnixTimestamp64Milli({until:Int64})
)
GROUP BY person, first_bucket
) AS history ON history.person = active.person
UNION ALL
SELECT person, next_bucket AS bucket, 'dormant' AS status
FROM (
SELECT person, bucket, toUnixTimestamp64Milli(toDateTime64(fromUnixTimestamp64Milli(bucket) + INTERVAL 1 WEEK, 3)) AS next_bucket
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL 1 WEEK, {timezone:String}), 3)) AS bucket
FROM (SELECT * FROM turmeric.events WHERE project_id = {project:String})
WHERE event = {p4:String} AND ts >= toDateTime64(fromUnixTimestamp64Milli(window_start) - INTERVAL 1 WEEK, 3) AND ts < fromUnixTimestamp64Milli({until:Int64})
)
GROUP BY person, bucket
) AS previous
ANTI LEFT JOIN (
SELECT person, bucket
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL 1 WEEK, {timezone:String}), 3)) AS bucket
FROM (SELECT * FROM turmeric.events WHERE project_id = {project:String})
WHERE event = {p4:String} AND ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64})
)
GROUP BY person, bucket
) AS current ON current.person = previous.person AND current.bucket = previous.next_bucket
WHERE next_bucket >= window_start AND next_bucket < toUnixTimestamp64Milli(toDateTime64(fromUnixTimestamp64Milli({until:Int64}), 3))
)
GROUP BY bucket
ORDER BY bucket

SELECT series, window, bucket, value FROM (
SELECT series, window, aligned AS bucket, value FROM (SELECT series, window, bucket, if(window = 0, bucket, bucket + {span:Int64}) AS aligned, value FROM (
SELECT toUInt32(0) AS series, toUInt8(0) AS window, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL 1 DAY, {timezone:String}), 3)) AS bucket, ifNull(toJSONString(count()), 'null') AS value
FROM (SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String})
WHERE event = {event_0:String} AND ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64})
GROUP BY bucket
UNION ALL
SELECT toUInt32(0) AS series, toUInt8(1) AS window, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL 1 DAY, {timezone:String}), 3)) AS bucket, ifNull(toJSONString(count()), 'null') AS value
FROM (SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String})
WHERE event = {event_0:String} AND ts >= fromUnixTimestamp64Milli({previous_since:Int64}) AND ts < fromUnixTimestamp64Milli({since:Int64})
GROUP BY bucket
)) WHERE window = 0 OR (series, aligned) IN (SELECT series, bucket FROM (
SELECT toUInt32(0) AS series, toUInt8(0) AS window, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL 1 DAY, {timezone:String}), 3)) AS bucket, ifNull(toJSONString(count()), 'null') AS value
FROM (SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String})
WHERE event = {event_0:String} AND ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64})
GROUP BY bucket
UNION ALL
SELECT toUInt32(0) AS series, toUInt8(1) AS window, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL 1 DAY, {timezone:String}), 3)) AS bucket, ifNull(toJSONString(count()), 'null') AS value
FROM (SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String})
WHERE event = {event_0:String} AND ts >= fromUnixTimestamp64Milli({previous_since:Int64}) AND ts < fromUnixTimestamp64Milli({since:Int64})
GROUP BY bucket
) WHERE window = 0)
) ORDER BY series, window, bucket

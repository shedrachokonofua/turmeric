SELECT series, window, bucket, value FROM (
SELECT toUInt32(0) AS series, window, bucket, ifNull(toJSONString((if(isNull(toFloat64({p6:Float64})) OR toFloat64({p6:Float64}) = 0, NULL, (((s0) + (s1))) / (toFloat64({p6:Float64}))))), 'null') AS value FROM (SELECT window, bucket, if(countIf(series = 0) = 0, 0, anyIf(JSONExtract(value, 'Nullable(Float64)'), series = 0)) AS s0, if(countIf(series = 1) = 0, 0, anyIf(JSONExtract(value, 'Nullable(Float64)'), series = 1)) AS s1 FROM (
SELECT toUInt32(0) AS series, toUInt8(0) AS window, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL 1 DAY, {timezone:String}), 3)) AS bucket, ifNull(toJSONString(count()), 'null') AS value
FROM (SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String})
WHERE event = {event_0:String} AND ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64})
GROUP BY bucket
UNION ALL
SELECT toUInt32(1) AS series, toUInt8(0) AS window, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL 1 DAY, {timezone:String}), 3)) AS bucket, ifNull(toJSONString(count()), 'null') AS value
FROM (SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String})
WHERE event = {event_1:String} AND ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64})
GROUP BY bucket
) GROUP BY window, bucket)
) ORDER BY series, window, bucket

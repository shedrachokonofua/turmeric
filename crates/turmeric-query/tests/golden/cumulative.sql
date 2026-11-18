SELECT series, window, bucket, value FROM (
SELECT series, window, bucket, if(JSONExtract(value, 'Nullable(Float64)') IS NULL, value, ifNull(toJSONString(sum(JSONExtract(value, 'Nullable(Float64)')) OVER (PARTITION BY series, window ORDER BY bucket ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)), 'null')) AS value FROM (
SELECT toUInt32(0) AS series, toUInt8(0) AS window, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL 1 DAY, {timezone:String}), 3)) AS bucket, ifNull(toJSONString(count()), 'null') AS value
FROM (SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String})
WHERE event = {event_0:String} AND ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64})
GROUP BY bucket
)
) ORDER BY series, window, bucket

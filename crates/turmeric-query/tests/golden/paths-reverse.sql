SELECT toUInt32(pos) AS step_index, label, next_label AS target, count() AS sessions FROM (
SELECT pos, label, leadInFrame(toNullable(label), 1) OVER (PARTITION BY session_id ORDER BY pos ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS next_label FROM (
SELECT session_id, toInt64(anchor_run) - toInt64(run) AS pos, run_label AS label FROM (
SELECT session_id, run, run_label, run_anchor, run_stop, ifNull(max(if(run_anchor = 1, run, NULL)) OVER (PARTITION BY session_id), 0) AS anchor_run FROM (
SELECT session_id, run, any(step_label) AS run_label, max(anchor_flag) AS run_anchor, max(stop_flag) AS run_stop FROM (
SELECT session_id, step_label, anchor_flag, stop_flag, sum(new_run) OVER (PARTITION BY session_id ORDER BY ts, uuid ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS run FROM (
SELECT session_id, ts, uuid, step_label, anchor_flag, stop_flag, if(seq = 1 OR step_label != previous_label, 1, 0) AS new_run FROM (SELECT session_id, ts, uuid, step_label, anchor_flag, stop_flag, row_number() OVER (PARTITION BY session_id ORDER BY ts, uuid) AS seq, lagInFrame(step_label, 1, '') OVER (PARTITION BY session_id ORDER BY ts, uuid ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS previous_label FROM (
SELECT session_id, ts, uuid, if(event = '$pageview', replaceRegexpAll(page_path, {p3:String}, {p4:String}), event) AS step_label, if(event = '$pageview' AND page_path = {p5:String}, 1, 0) AS anchor_flag, 0 AS stop_flag FROM (
SELECT session_id, ts, uuid, event, JSONExtractString(properties, '$pathname') AS page_path FROM (SELECT * FROM turmeric.events WHERE project_id = {project:String}) WHERE ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64}) AND session_id != '' AND ((event = '$pageview' AND JSONType(properties, '$pathname') = 'String') OR NOT startsWith(event, '$'))
)
))
)
) GROUP BY session_id, run
)
) WHERE anchor_run > 0 AND run <= anchor_run
)
) WHERE pos <= {p6:UInt32} GROUP BY step_index, label, target ORDER BY step_index, label, target

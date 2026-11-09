WITH linked AS (
SELECT pos, label, leadInFrame(toNullable(label), 1) OVER (PARTITION BY session_id ORDER BY pos ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS next_label FROM (
SELECT session_id, toInt64(anchor_run) - toInt64(run) AS pos, run_label AS label FROM (
SELECT session_id, run, run_label, run_anchor, run_stop, ifNull(max(if(run_anchor = 1, run, NULL)) OVER (PARTITION BY session_id), 0) AS anchor_run FROM (
SELECT session_id, run, any(step_label) AS run_label, max(anchor_flag) AS run_anchor, max(stop_flag) AS run_stop FROM (
SELECT session_id, step_label, anchor_flag, stop_flag, sum(new_run) OVER (PARTITION BY session_id ORDER BY ts, uuid ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS run FROM (
SELECT session_id, ts, uuid, step_label, anchor_flag, stop_flag, if(seq = 1 OR step_label != previous_label, 1, 0) AS new_run FROM (SELECT session_id, ts, uuid, step_label, anchor_flag, stop_flag, row_number() OVER (PARTITION BY session_id ORDER BY ts, uuid) AS seq, lagInFrame(step_label, 1, '') OVER (PARTITION BY session_id ORDER BY ts, uuid ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS previous_label FROM (
WITH pages AS (
SELECT session_id, ts, uuid, event, page_path, page_base FROM (SELECT session_id, ts, uuid, event, page_path, page_base, row_number() OVER (PARTITION BY session_id ORDER BY ts, uuid) AS step_seq FROM (SELECT session_id, ts, uuid, event, JSONExtractString(properties, '$pathname') AS page_path, page_path AS page_base FROM (SELECT * FROM turmeric.events WHERE project_id = {project:String}) WHERE ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64}) AND session_id != '' AND (event != '$pageview' OR JSONType(properties, '$pathname') = 'String') AND (event != '$pageview' OR (length(page_path) <= {p3:UInt64} AND length(page_base) <= {p3:UInt64}) OR throwIf(event = '$pageview' AND (length(page_path) > {p3:UInt64} OR length(page_base) > {p3:UInt64}), 'path label exceeds the 1024-byte limit; add filters') = 1) AND (length(event) <= {p3:UInt64} OR throwIf(length(event) > {p3:UInt64}, 'an event name exceeds the 1024-byte step label limit; add filters') = 1))) WHERE step_seq <= {p8:UInt64} OR throwIf(step_seq > {p8:UInt64}, 'a session has more than 1000 steps in the window; narrow the date range or add filters') = 1
) SELECT session_id, ts, uuid, if(event = '$pageview', replaceRegexpAll(replaceRegexpAll(substr(page_base, 1, {p3:UInt64}), {p4:String}, {p5:String}), {p6:String}, {p7:String}), event) AS step_label, if(event = '$pageview' AND page_path = {p9:String}, 1, 0) AS anchor_flag, 0 AS stop_flag FROM pages
))
)
) GROUP BY session_id, run
)
) WHERE anchor_run > 0 AND run <= anchor_run
)
), rows AS (SELECT toUInt32(pos) AS step_index, label, target, count() AS sessions FROM (SELECT pos, label, multiIf(pos < {p10:UInt32}, next_label, next_label IS NULL, NULL, '') AS target FROM linked WHERE pos <= {p10:UInt32}) GROUP BY pos, label, target) SELECT step_index, label, target, sessions FROM (SELECT *, throwIf(sum(length(label) + coalesce(length(target), 0)) OVER (ORDER BY step_index, label, target ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) > {p11:UInt64}, 'path result exceeds the label byte budget; lower max_steps or add filters') AS over_budget FROM rows) WHERE over_budget = 0 ORDER BY step_index, label, target

-- [INFERENCE] Scores are additive evidence, not a calibrated probability.
-- Session frustration = least(100, sumMerge(frustration_weight)).
-- Notability = least(100, sumMerge(frustration_weight) +
-- 20 * sumMerge(error_count) + 5 * sumMerge(console_error_count) +
-- 10 * sumMerge(network_error_count) + 10 * sumMerge(poor_vital_count)).
-- Read-time caps keep the formula independent of insert blocks and merges.
ALTER TABLE turmeric.sessions
    ADD COLUMN IF NOT EXISTS rageclick_count AggregateFunction(sum, UInt64),
    ADD COLUMN IF NOT EXISTS dead_click_count AggregateFunction(sum, UInt64),
    ADD COLUMN IF NOT EXISTS slow_click_count AggregateFunction(sum, UInt64),
    ADD COLUMN IF NOT EXISTS error_click_count AggregateFunction(sum, UInt64),
    ADD COLUMN IF NOT EXISTS api_error_click_count AggregateFunction(sum, UInt64),
    ADD COLUMN IF NOT EXISTS mouse_thrash_count AggregateFunction(sum, UInt64),
    ADD COLUMN IF NOT EXISTS excessive_scroll_count AggregateFunction(sum, UInt64),
    ADD COLUMN IF NOT EXISTS hover_thrash_count AggregateFunction(sum, UInt64),
    ADD COLUMN IF NOT EXISTS field_thrash_count AggregateFunction(sum, UInt64),
    ADD COLUMN IF NOT EXISTS zero_click_page_count AggregateFunction(sum, UInt64),
    ADD COLUMN IF NOT EXISTS inactivity_count AggregateFunction(sum, UInt64),
    ADD COLUMN IF NOT EXISTS back_and_forth_count AggregateFunction(sum, UInt64),
    ADD COLUMN IF NOT EXISTS frustration_weight AggregateFunction(sum, UInt64),
    ADD COLUMN IF NOT EXISTS poor_vital_count AggregateFunction(sum, UInt64);

CREATE MATERIALIZED VIEW IF NOT EXISTS turmeric.sessions_frustration_mv TO turmeric.sessions AS
SELECT project_id, session_id, argMaxState(distinct_id, ts) AS distinct_id,
    minState(ts) AS `start`, maxState(ts) AS `end`,
    sumState(toUInt64(event = '$rageclick')) AS rageclick_count,
    sumState(toUInt64(event = '$dead_click')) AS dead_click_count,
    sumState(toUInt64(event = '$slow_click')) AS slow_click_count,
    sumState(toUInt64(event = '$error_click')) AS error_click_count,
    sumState(toUInt64(event = '$api_error_click')) AS api_error_click_count,
    sumState(toUInt64(event = '$mouse_thrash')) AS mouse_thrash_count,
    sumState(toUInt64(event = '$excessive_scroll')) AS excessive_scroll_count,
    sumState(toUInt64(event = '$hover_thrash')) AS hover_thrash_count,
    sumState(toUInt64(event = '$field_thrash')) AS field_thrash_count,
    sumState(toUInt64(event = '$zero_click_page')) AS zero_click_page_count,
    sumState(toUInt64(event = '$inactivity')) AS inactivity_count,
    sumState(toUInt64(event = '$back_and_forth')) AS back_and_forth_count,
    sumState(transform(event,
        ['$rageclick', '$dead_click', '$slow_click', '$error_click', '$api_error_click', '$mouse_thrash', '$excessive_scroll', '$hover_thrash', '$field_thrash', '$zero_click_page', '$inactivity', '$back_and_forth'],
        [toUInt64(20), 10, 10, 25, 25, 10, 10, 5, 15, 5, 5, 10], toUInt64(0))) AS frustration_weight,
    max(expire_at) AS expire_at
FROM turmeric.events GROUP BY project_id, session_id;

CREATE MATERIALIZED VIEW IF NOT EXISTS turmeric.sessions_poor_vitals_mv TO turmeric.sessions AS
SELECT project_id, session_id, sumState(toUInt64(rating = 'poor')) AS poor_vital_count,
    max(expire_at) AS expire_at
FROM turmeric.vitals GROUP BY project_id, session_id;

CREATE VIEW IF NOT EXISTS turmeric.session_frustration AS
SELECT project_id, session_id,
    least(100, sumMerge(frustration_weight)) AS frustration_score,
    least(100, sumMerge(frustration_weight) + 20 * sumMerge(error_count) +
        5 * sumMerge(console_error_count) + 10 * sumMerge(network_error_count) +
        10 * sumMerge(poor_vital_count)) AS notability
FROM turmeric.sessions GROUP BY project_id, session_id;

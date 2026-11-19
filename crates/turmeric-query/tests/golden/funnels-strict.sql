SELECT '' AS dimension, toUInt32(step) AS step, count() AS persons, CAST(NULL AS Nullable(Float64)) AS average_time, CAST(NULL AS Nullable(Float64)) AS median_time
FROM (
SELECT person, level
FROM (
SELECT person, tupleElement(chain, 6) AS level, arrayResize(tupleElement(chain, 8), 3, toUInt64(0)) AS step_at, tupleElement(chain, 7) AS entry_ts
FROM (
SELECT person, arrayFold((state, event) -> arrayElement(arrayMap(adv -> arrayElement(arrayMap(live -> tuple(live.1, live.2, live.3, live.4, live.5, if(arrayMax(live.1) > state.6 OR (arrayMax(live.1) = state.6 AND arrayMax(live.1) > 0 AND arrayElement(live.2, arrayMax(live.1)) < state.7), arrayMax(live.1), state.6), if(arrayMax(live.1) > state.6 OR (arrayMax(live.1) = state.6 AND arrayMax(live.1) > 0 AND arrayElement(live.2, arrayMax(live.1)) < state.7), arrayElement(live.2, arrayMax(live.1)), state.7), if(arrayMax(live.1) > state.6 OR (arrayMax(live.1) = state.6 AND arrayMax(live.1) > 0 AND arrayElement(live.2, arrayMax(live.1)) < state.7), arrayElement(live.3, arrayMax(live.1)), state.8), if(arrayMax(live.1) > state.6 OR (arrayMax(live.1) = state.6 AND arrayMax(live.1) > 0 AND arrayElement(live.2, arrayMax(live.1)) < state.7), arrayElement(live.4, arrayMax(live.1)), state.9), if(arrayMax(live.1) > state.6 OR (arrayMax(live.1) = state.6 AND arrayMax(live.1) > 0 AND arrayElement(live.2, arrayMax(live.1)) < state.7), arrayElement(live.5, arrayMax(live.1)), state.10)), [tuple(arrayMap(k -> if(k = 1, toUInt16(arrayElement(tupleElement(event, 2), 1)), if(arrayElement(adv, k) = 1, toUInt16(k), toUInt16(0))), range(1, 4)), arrayMap(k -> if(k = 1, tupleElement(event, 1), if(arrayElement(adv, k) = 1, arrayElement(state.2, k - 1), toUInt64(0))), range(1, 4)), arrayMap(k -> if(k = 1, [tupleElement(event, 1)], if(arrayElement(adv, k) = 1, arrayPushBack(arrayElement(state.3, k - 1), tupleElement(event, 1)), CAST([] AS Array(UInt64)))), range(1, 4)), arrayMap(k -> if(k = 1, [''], if(arrayElement(adv, k) = 1, arrayPushBack(arrayElement(state.4, k - 1), ''), CAST([] AS Array(String)))), range(1, 4)), arrayMap(k -> if(k = 1, '', if(arrayElement(adv, k) = 1, arrayElement(state.5, k - 1), '')), range(1, 4)))]), 1), [arrayMap(k -> if(k > 1 AND arrayElement(state.1, k - 1) = k - 1 AND arrayElement(tupleElement(event, 2), k) = 1 AND tupleElement(event, 1) < arrayElement(state.2, k - 1) + {funnel_window:UInt64} + 1, toUInt8(1), toUInt8(0)), range(1, 4))]), 1), events, tuple(CAST([] AS Array(UInt16)), CAST([] AS Array(UInt64)), CAST([] AS Array(Array(UInt64))), CAST([] AS Array(Array(String))), CAST([] AS Array(String)), toUInt16(0), toUInt64(0), CAST([] AS Array(UInt64)), CAST([] AS Array(String)), '')) AS chain, events
FROM (
SELECT person, arrayMap(event -> tuple(tupleElement(event, 2), tupleElement(event, 3)), arraySort(row -> tupleElement(row, 1), groupArray(tuple(ordinal, step_ts, [toUInt8(m1), toUInt8(m2), toUInt8(m3)])))) AS events
FROM (
SELECT *, row_number() OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS ordinal
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toUInt64(toUnixTimestamp(toDateTime(ts))) AS step_ts, uuid, (event = {p1:String}) AS m1, (event = {p2:String}) AS m2, (event = {p3:String}) AS m3, if(m1, 1, if(m2, 2, if(m3, 3, 0))) AS step_idx
FROM (SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String})
WHERE ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64})
ORDER BY person, step_ts, step_idx, uuid
)
)
GROUP BY person
)
)
)
WHERE level > 0
)
ARRAY JOIN range(1, level + 1) AS step
GROUP BY dimension, step
ORDER BY dimension, step

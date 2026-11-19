SELECT '' AS dimension, toUInt32(step) AS step, count() AS persons, CAST(NULL AS Nullable(Float64)) AS average_time, CAST(NULL AS Nullable(Float64)) AS median_time
FROM (
SELECT person, level
FROM (
SELECT person, tupleElement(chain, 7) AS level, arrayResize(tupleElement(chain, 9), 3, toUInt64(0)) AS step_at, tupleElement(chain, 8) AS entry_ts
FROM (
SELECT person, arrayFold((state, event) -> if(length(tupleElement(event, 3)) = 0 AND length(state.1) = 0, state, arrayElement(arrayMap(at -> if(at = 0 AND NOT (arrayElement(tupleElement(event, 3), 1) = 1), state, arrayElement(arrayMap(grown -> tuple(tupleElement(grown, 1), tupleElement(grown, 2), tupleElement(grown, 3), tupleElement(grown, 4), tupleElement(grown, 5), tupleElement(grown, 6), if(tupleElement(grown, 7) > state.7 OR (tupleElement(grown, 7) = state.7 AND tupleElement(grown, 8) < state.8), tupleElement(grown, 7), state.7), if(tupleElement(grown, 7) > state.7 OR (tupleElement(grown, 7) = state.7 AND tupleElement(grown, 8) < state.8), tupleElement(grown, 8), state.8), if(tupleElement(grown, 7) > state.7 OR (tupleElement(grown, 7) = state.7 AND tupleElement(grown, 8) < state.8), tupleElement(grown, 9), state.9), CAST(if(tupleElement(grown, 7) > state.7 OR (tupleElement(grown, 7) = state.7 AND tupleElement(grown, 8) < state.8), tupleElement(grown, 10), state.10) AS Array(String)), if(tupleElement(grown, 7) > state.7 OR (tupleElement(grown, 7) = state.7 AND tupleElement(grown, 8) < state.8), tupleElement(grown, 11), state.11)), [tuple(arrayPushBack(state.1, if(at > 0, toUInt16(arrayElement(state.1, at) + 1), toUInt16(1))), arrayPushBack(state.2, tupleElement(event, 1)), arrayPushBack(state.3, if(at > 0, arrayElement(state.3, at), tupleElement(event, 2))), arrayPushBack(state.4, if(at > 0, arrayPushBack(arrayElement(state.4, at), tupleElement(event, 2)), [tupleElement(event, 2)])), arrayPushBack(state.5, if(at > 0, arrayPushBack(arrayElement(state.5, at), ''), [''])), arrayPushBack(state.6, if(at > 0, arrayElement(state.6, at), '')), if(at > 0, toUInt16(arrayElement(state.1, at) + 1), toUInt16(1)), if(at > 0, arrayElement(state.3, at), tupleElement(event, 2)), if(at > 0, arrayPushBack(arrayElement(state.4, at), tupleElement(event, 2)), [tupleElement(event, 2)]), if(at > 0, arrayPushBack(arrayElement(state.5, at), ''), ['']), if(at > 0, arrayElement(state.6, at), ''))]), 1)), [arrayFirstIndex(i -> arrayElement(state.1, i) < toUInt16(3) AND arrayElement(tupleElement(event, 3), toUInt32(arrayElement(state.1, i) + 1)) = 1 AND arrayElement(state.2, i) + 1 = tupleElement(event, 1) AND tupleElement(event, 2) < arrayElement(state.3, i) + {funnel_window:UInt64} + 1, range(1, length(state.1) + 1))]), 1)), events, tuple(CAST([] AS Array(UInt16)), CAST([] AS Array(UInt64)), CAST([] AS Array(UInt64)), CAST([] AS Array(Array(UInt64))), CAST([] AS Array(Array(String))), CAST([] AS Array(String)), toUInt16(0), toUInt64(0), CAST([] AS Array(UInt64)), CAST([] AS Array(String)), '')) AS chain, events
FROM (
SELECT person, arrayPushBack(arrayMap(event -> tuple(tupleElement(event, 1), tupleElement(event, 2), tupleElement(event, 3)), arraySort(row -> tupleElement(row, 1), groupArray(tuple(ordinal, step_ts, [toUInt8(m1), toUInt8(m2), toUInt8(m3)])))), tuple(toUInt64(0), toUInt64(0), CAST([] AS Array(UInt8)))) AS events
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

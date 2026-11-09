SELECT '' AS dimension, toUInt32(step) AS step, count() AS persons, CAST(NULL AS Nullable(Float64)) AS average_time, CAST(NULL AS Nullable(Float64)) AS median_time
FROM (
SELECT person, level
FROM (
SELECT person, tupleElement(chain, 6) AS level, arrayResize(tupleElement(chain, 8), 3, toUInt64(0)) AS step_at, tupleElement(chain, 7) AS entry_ts
FROM (
SELECT person, arrayFold((state, event) -> if(arrayElement(tupleElement(event, 2), 1) = 0 AND state.1 = toUInt16(0), state, tuple(if((arrayElement(tupleElement(event, 2), toUInt32(state.1 + 1)) = 1 AND (state.1 = toUInt16(0) OR tupleElement(event, 1) < if(state.1 = toUInt16(0), tupleElement(event, 1), state.2) + {funnel_window:UInt64} + 1)), toUInt16(state.1 + 1), if((arrayElement(tupleElement(event, 2), 1) = 1 AND NOT (arrayElement(tupleElement(event, 2), toUInt32(state.1 + 1)) = 1 AND (state.1 = toUInt16(0) OR tupleElement(event, 1) < if(state.1 = toUInt16(0), tupleElement(event, 1), state.2) + {funnel_window:UInt64} + 1))), toUInt16(1), toUInt16(0))), if((arrayElement(tupleElement(event, 2), toUInt32(state.1 + 1)) = 1 AND (state.1 = toUInt16(0) OR tupleElement(event, 1) < if(state.1 = toUInt16(0), tupleElement(event, 1), state.2) + {funnel_window:UInt64} + 1)), if(state.1 = toUInt16(0), tupleElement(event, 1), state.2), if((arrayElement(tupleElement(event, 2), 1) = 1 AND NOT (arrayElement(tupleElement(event, 2), toUInt32(state.1 + 1)) = 1 AND (state.1 = toUInt16(0) OR tupleElement(event, 1) < if(state.1 = toUInt16(0), tupleElement(event, 1), state.2) + {funnel_window:UInt64} + 1))), tupleElement(event, 1), toUInt64(0))), if((arrayElement(tupleElement(event, 2), toUInt32(state.1 + 1)) = 1 AND (state.1 = toUInt16(0) OR tupleElement(event, 1) < if(state.1 = toUInt16(0), tupleElement(event, 1), state.2) + {funnel_window:UInt64} + 1)), arrayPushBack(state.3, tupleElement(event, 1)), if((arrayElement(tupleElement(event, 2), 1) = 1 AND NOT (arrayElement(tupleElement(event, 2), toUInt32(state.1 + 1)) = 1 AND (state.1 = toUInt16(0) OR tupleElement(event, 1) < if(state.1 = toUInt16(0), tupleElement(event, 1), state.2) + {funnel_window:UInt64} + 1))), [tupleElement(event, 1)], CAST([] AS Array(UInt64)))), state.4, state.5, if((state.1 > state.6 OR (state.1 = state.6 AND state.1 > toUInt16(0) AND state.2 < state.7)), state.1, state.6), if((state.1 > state.6 OR (state.1 = state.6 AND state.1 > toUInt16(0) AND state.2 < state.7)), state.2, state.7), if((state.1 > state.6 OR (state.1 = state.6 AND state.1 > toUInt16(0) AND state.2 < state.7)), state.3, state.8), if((state.1 > state.6 OR (state.1 = state.6 AND state.1 > toUInt16(0) AND state.2 < state.7)), state.4, state.9), if((state.1 > state.6 OR (state.1 = state.6 AND state.1 > toUInt16(0) AND state.2 < state.7)), state.5, state.10))), events, tuple(toUInt16(0), toUInt64(0), CAST([] AS Array(UInt64)), CAST([] AS Array(Nullable(String))), '', toUInt16(0), toUInt64(0), CAST([] AS Array(UInt64)), CAST([] AS Array(Nullable(String))), '')) AS chain, events
FROM (
SELECT dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) AS person, toDateTime(ts) AS funnel_ts, uuid, (event = {p1:String}) AS m1, (event = {p2:String}) AS m2, (event = {p3:String}) AS m3, if(m1, 1, if(m2, 2, if(m3, 3, 0))) AS step_idx, event, properties, distinct_id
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

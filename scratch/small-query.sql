CREATE TABLE actual ENGINE=Memory AS
SELECT person, level, arrayResize(arrayMap(row -> tupleElement(row, 2), chain), 4, toUInt64(0)) AS step_at,
entry_ts, arrayStringConcat(arrayMap(x -> toString(x), arraySlice(arrayMap(row -> tupleElement(row, 2), chain), 1, level)), ',') AS seconds
FROM (
SELECT person, level, end_pos, entry_ts,
arraySort(row -> tupleElement(row, 1), groupArray(tuple(pos, step_ts))) AS chain
FROM (
SELECT *, tupleElement(winner, 1) AS end_pos, tupleElement(winner, 2) AS entry_ts
FROM (
SELECT *, max(level_row) OVER (PARTITION BY person) AS level,
argMin(tuple(pos, entry_row), tuple(-toInt64(level_row), pos)) OVER (PARTITION BY person) AS winner
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, step_idx, pos, c4, e4,
       if(c4 = 1, toUInt8(4), prior_level) AS level_row,
       if(c4 = 1, e4, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c3) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc3,
lagInFrame(e3) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe3,
level_row AS prior_level, entry_row AS prior_entry,
if(pc3 = 1 AND m4 AND step_ts < pe3 + 59 + 1, toUInt8(1), toUInt8(0)) AS c4,
if(c4 = 1, pe3, toUInt64(0)) AS e4
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, step_idx, pos, c3, e3,
       if(c3 = 1, toUInt8(3), prior_level) AS level_row,
       if(c3 = 1, e3, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c2) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc2,
lagInFrame(e2) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe2,
level_row AS prior_level, entry_row AS prior_entry,
if(pc2 = 1 AND m3 AND step_ts < pe2 + 59 + 1, toUInt8(1), toUInt8(0)) AS c3,
if(c3 = 1, pe2, toUInt64(0)) AS e3
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, step_idx, pos, c2, e2,
       if(c2 = 1, toUInt8(2), prior_level) AS level_row,
       if(c2 = 1, e2, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c1) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc1,
lagInFrame(e1) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe1,
level_row AS prior_level, entry_row AS prior_entry,
if(pc1 = 1 AND m2 AND step_ts < pe1 + 59 + 1, toUInt8(1), toUInt8(0)) AS c2,
if(c2 = 1, pe1, toUInt64(0)) AS e2
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, step_idx, pos, toUInt8(m1) AS c1, if(m1, step_ts, toUInt64(0)) AS e1,
       toUInt8(m1) AS level_row, if(m1, step_ts, toUInt64(0)) AS entry_row
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, step_idx, row_number() OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pos
FROM (
SELECT person, step_ts, uuid, (event='A') AS m1, (event='B') AS m2, (event='A') AS m3, (event='C') AS m4,
       if(m1, 1, if(m2, 2, if(m3, 3, if(m4, 4, 0)))) AS step_idx
FROM events
ORDER BY person, step_ts, step_idx, uuid
)
)
)
)
)
)
)
)
)
)
)
WHERE level > 0 AND toInt64(pos) >= toInt64(end_pos) - toInt64(level) + 1 AND pos <= end_pos
GROUP BY person, level, end_pos, entry_ts
);

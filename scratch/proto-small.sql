CREATE TABLE events (person String, step_ts UInt64, uuid String, event String) ENGINE=Memory;
INSERT INTO events SELECT 'p1' AS person, toUInt64(0) AS step_ts, 'u0' AS uuid, 'A' AS event
UNION ALL
SELECT 'p1' AS person, toUInt64(6) AS step_ts, 'u1' AS uuid, 'B' AS event
UNION ALL
SELECT 'p1' AS person, toUInt64(12) AS step_ts, 'u2' AS uuid, 'A' AS event
UNION ALL
SELECT 'p1' AS person, toUInt64(18) AS step_ts, 'u3' AS uuid, 'C' AS event
UNION ALL
SELECT 'p2' AS person, toUInt64(0) AS step_ts, 'u4' AS uuid, 'A' AS event
UNION ALL
SELECT 'p2' AS person, toUInt64(1) AS step_ts, 'u5' AS uuid, 'A' AS event
UNION ALL
SELECT 'p2' AS person, toUInt64(2) AS step_ts, 'u6' AS uuid, 'A' AS event
UNION ALL
SELECT 'p2' AS person, toUInt64(3) AS step_ts, 'u7' AS uuid, 'C' AS event
UNION ALL
SELECT 'p3' AS person, toUInt64(0) AS step_ts, 'u8' AS uuid, 'A' AS event
UNION ALL
SELECT 'p3' AS person, toUInt64(1) AS step_ts, 'u9' AS uuid, 'B' AS event
UNION ALL
SELECT 'p3' AS person, toUInt64(2) AS step_ts, 'u10' AS uuid, 'X' AS event
UNION ALL
SELECT 'p3' AS person, toUInt64(3) AS step_ts, 'u11' AS uuid, 'A' AS event
UNION ALL
SELECT 'p3' AS person, toUInt64(4) AS step_ts, 'u12' AS uuid, 'C' AS event
UNION ALL
SELECT 'p4' AS person, toUInt64(0) AS step_ts, 'u13' AS uuid, 'A' AS event
UNION ALL
SELECT 'p4' AS person, toUInt64(60) AS step_ts, 'u14' AS uuid, 'B' AS event
UNION ALL
SELECT 'p4' AS person, toUInt64(61) AS step_ts, 'u15' AS uuid, 'A' AS event
UNION ALL
SELECT 'p4' AS person, toUInt64(62) AS step_ts, 'u16' AS uuid, 'C' AS event
UNION ALL
SELECT 'p5' AS person, toUInt64(0) AS step_ts, 'u17' AS uuid, 'A' AS event
UNION ALL
SELECT 'p5' AS person, toUInt64(50) AS step_ts, 'u18' AS uuid, 'A' AS event
UNION ALL
SELECT 'p5' AS person, toUInt64(100) AS step_ts, 'u19' AS uuid, 'A' AS event
UNION ALL
SELECT 'p5' AS person, toUInt64(150) AS step_ts, 'u20' AS uuid, 'A' AS event
UNION ALL
SELECT 'p5' AS person, toUInt64(200) AS step_ts, 'u21' AS uuid, 'B' AS event
UNION ALL
SELECT 'p6' AS person, toUInt64(0) AS step_ts, 'u22' AS uuid, 'A' AS event
UNION ALL
SELECT 'p6' AS person, toUInt64(1) AS step_ts, 'u23' AS uuid, 'B' AS event
UNION ALL
SELECT 'p6' AS person, toUInt64(2) AS step_ts, 'u24' AS uuid, 'A' AS event
UNION ALL
SELECT 'p6' AS person, toUInt64(3) AS step_ts, 'u25' AS uuid, 'B' AS event
UNION ALL
SELECT 'p6' AS person, toUInt64(4) AS step_ts, 'u26' AS uuid, 'A' AS event
UNION ALL
SELECT 'p6' AS person, toUInt64(5) AS step_ts, 'u27' AS uuid, 'C' AS event
UNION ALL
SELECT 'p7' AS person, toUInt64(0) AS step_ts, 'u28' AS uuid, 'X' AS event
UNION ALL
SELECT 'p7' AS person, toUInt64(1) AS step_ts, 'u29' AS uuid, 'Y' AS event;
CREATE TABLE expected (person String, level UInt8, entry UInt64, seconds String) ENGINE=Memory;
INSERT INTO expected SELECT 'p1' AS person, toUInt8(4) AS level, toUInt64(0) AS entry, '0,6,12,18' AS seconds
UNION ALL
SELECT 'p2' AS person, toUInt8(1) AS level, toUInt64(0) AS entry, '0' AS seconds
UNION ALL
SELECT 'p3' AS person, toUInt8(2) AS level, toUInt64(0) AS entry, '0,1' AS seconds
UNION ALL
SELECT 'p4' AS person, toUInt8(1) AS level, toUInt64(0) AS entry, '0' AS seconds
UNION ALL
SELECT 'p5' AS person, toUInt8(2) AS level, toUInt64(150) AS entry, '150,200' AS seconds
UNION ALL
SELECT 'p6' AS person, toUInt8(4) AS level, toUInt64(2) AS entry, '2,3,4,5' AS seconds
UNION ALL
SELECT 'p7' AS person, toUInt8(0) AS level, toUInt64(0) AS entry, '' AS seconds;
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
SELECT 'MISMATCH' AS kind, coalesce(a.person, e.person) AS person, a.level AS got_level, e.level AS want_level, a.entry_ts AS got_entry, e.entry AS want_entry, a.seconds AS got_seconds, e.seconds AS want_seconds
FROM actual AS a FULL OUTER JOIN expected AS e USING person
WHERE a.person IS NULL OR e.person IS NULL OR a.level != e.level OR a.entry_ts != e.entry OR a.seconds != e.seconds;
SELECT count() AS mismatches FROM (SELECT coalesce(a.person, e.person) AS person FROM actual AS a FULL OUTER JOIN expected AS e USING person WHERE a.person IS NULL OR e.person IS NULL OR a.level != e.level OR a.entry_ts != e.entry OR a.seconds != e.seconds);

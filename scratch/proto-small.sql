CREATE TABLE events (person String, step_ts UInt64, uuid String, event String) ENGINE=Memory;
INSERT INTO events VALUES
  ('p1', 0, 'u0', 'A'),
  ('p1', 6, 'u1', 'B'),
  ('p1', 12, 'u2', 'A'),
  ('p1', 18, 'u3', 'C'),
  ('p2', 0, 'u4', 'A'),
  ('p2', 1, 'u5', 'A'),
  ('p2', 2, 'u6', 'A'),
  ('p2', 3, 'u7', 'C'),
  ('p3', 0, 'u8', 'A'),
  ('p3', 1, 'u9', 'B'),
  ('p3', 2, 'u10', 'X'),
  ('p3', 3, 'u11', 'A'),
  ('p3', 4, 'u12', 'C'),
  ('p4', 0, 'u13', 'A'),
  ('p4', 60, 'u14', 'B'),
  ('p4', 61, 'u15', 'A'),
  ('p4', 62, 'u16', 'C'),
  ('p5', 0, 'u17', 'A'),
  ('p5', 50, 'u18', 'A'),
  ('p5', 100, 'u19', 'A'),
  ('p5', 150, 'u20', 'A'),
  ('p5', 200, 'u21', 'B'),
  ('p6', 0, 'u22', 'A'),
  ('p6', 1, 'u23', 'B'),
  ('p6', 2, 'u24', 'A'),
  ('p6', 3, 'u25', 'B'),
  ('p6', 4, 'u26', 'A'),
  ('p6', 5, 'u27', 'C'),
  ('p7', 0, 'u28', 'X'),
  ('p7', 1, 'u29', 'Y');
CREATE TABLE expected (person String, level UInt8, entry UInt64, seconds String) ENGINE=Memory;
INSERT INTO expected VALUES
  ('p1', 4, 0, '0,6,12,18'),
  ('p2', 1, 0, '0'),
  ('p3', 2, 0, '0,1'),
  ('p4', 1, 0, '0'),
  ('p5', 2, 150, '150,200'),
  ('p6', 4, 2, '2,3,4,5'),
  ('p7', 0, 0, '');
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


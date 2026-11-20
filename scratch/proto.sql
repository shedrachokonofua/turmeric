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

CREATE TABLE big (person String, step_ts UInt64, uuid String, event String) ENGINE=Memory;
INSERT INTO big SELECT 'many', toUInt64(number), toString(number), 'A' FROM numbers(150000);
CREATE TABLE big_actual ENGINE=Memory AS
SELECT person, level, arrayResize(arrayMap(row -> tupleElement(row, 2), chain), 26, toUInt64(0)) AS step_at,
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
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c26, e26,
       if(c26 = 1, toUInt8(26), prior_level) AS level_row,
       if(c26 = 1, e26, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c25) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc25,
lagInFrame(e25) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe25,
level_row AS prior_level, entry_row AS prior_entry,
if(pc25 = 1 AND m26 AND step_ts < pe25 + 59 + 1, toUInt8(1), toUInt8(0)) AS c26,
if(c26 = 1, pe25, toUInt64(0)) AS e26
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c25, e25,
       if(c25 = 1, toUInt8(25), prior_level) AS level_row,
       if(c25 = 1, e25, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c24) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc24,
lagInFrame(e24) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe24,
level_row AS prior_level, entry_row AS prior_entry,
if(pc24 = 1 AND m25 AND step_ts < pe24 + 59 + 1, toUInt8(1), toUInt8(0)) AS c25,
if(c25 = 1, pe24, toUInt64(0)) AS e25
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c24, e24,
       if(c24 = 1, toUInt8(24), prior_level) AS level_row,
       if(c24 = 1, e24, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c23) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc23,
lagInFrame(e23) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe23,
level_row AS prior_level, entry_row AS prior_entry,
if(pc23 = 1 AND m24 AND step_ts < pe23 + 59 + 1, toUInt8(1), toUInt8(0)) AS c24,
if(c24 = 1, pe23, toUInt64(0)) AS e24
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c23, e23,
       if(c23 = 1, toUInt8(23), prior_level) AS level_row,
       if(c23 = 1, e23, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c22) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc22,
lagInFrame(e22) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe22,
level_row AS prior_level, entry_row AS prior_entry,
if(pc22 = 1 AND m23 AND step_ts < pe22 + 59 + 1, toUInt8(1), toUInt8(0)) AS c23,
if(c23 = 1, pe22, toUInt64(0)) AS e23
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c22, e22,
       if(c22 = 1, toUInt8(22), prior_level) AS level_row,
       if(c22 = 1, e22, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c21) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc21,
lagInFrame(e21) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe21,
level_row AS prior_level, entry_row AS prior_entry,
if(pc21 = 1 AND m22 AND step_ts < pe21 + 59 + 1, toUInt8(1), toUInt8(0)) AS c22,
if(c22 = 1, pe21, toUInt64(0)) AS e22
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c21, e21,
       if(c21 = 1, toUInt8(21), prior_level) AS level_row,
       if(c21 = 1, e21, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c20) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc20,
lagInFrame(e20) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe20,
level_row AS prior_level, entry_row AS prior_entry,
if(pc20 = 1 AND m21 AND step_ts < pe20 + 59 + 1, toUInt8(1), toUInt8(0)) AS c21,
if(c21 = 1, pe20, toUInt64(0)) AS e21
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c20, e20,
       if(c20 = 1, toUInt8(20), prior_level) AS level_row,
       if(c20 = 1, e20, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c19) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc19,
lagInFrame(e19) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe19,
level_row AS prior_level, entry_row AS prior_entry,
if(pc19 = 1 AND m20 AND step_ts < pe19 + 59 + 1, toUInt8(1), toUInt8(0)) AS c20,
if(c20 = 1, pe19, toUInt64(0)) AS e20
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c19, e19,
       if(c19 = 1, toUInt8(19), prior_level) AS level_row,
       if(c19 = 1, e19, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c18) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc18,
lagInFrame(e18) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe18,
level_row AS prior_level, entry_row AS prior_entry,
if(pc18 = 1 AND m19 AND step_ts < pe18 + 59 + 1, toUInt8(1), toUInt8(0)) AS c19,
if(c19 = 1, pe18, toUInt64(0)) AS e19
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c18, e18,
       if(c18 = 1, toUInt8(18), prior_level) AS level_row,
       if(c18 = 1, e18, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c17) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc17,
lagInFrame(e17) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe17,
level_row AS prior_level, entry_row AS prior_entry,
if(pc17 = 1 AND m18 AND step_ts < pe17 + 59 + 1, toUInt8(1), toUInt8(0)) AS c18,
if(c18 = 1, pe17, toUInt64(0)) AS e18
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c17, e17,
       if(c17 = 1, toUInt8(17), prior_level) AS level_row,
       if(c17 = 1, e17, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c16) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc16,
lagInFrame(e16) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe16,
level_row AS prior_level, entry_row AS prior_entry,
if(pc16 = 1 AND m17 AND step_ts < pe16 + 59 + 1, toUInt8(1), toUInt8(0)) AS c17,
if(c17 = 1, pe16, toUInt64(0)) AS e17
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c16, e16,
       if(c16 = 1, toUInt8(16), prior_level) AS level_row,
       if(c16 = 1, e16, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c15) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc15,
lagInFrame(e15) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe15,
level_row AS prior_level, entry_row AS prior_entry,
if(pc15 = 1 AND m16 AND step_ts < pe15 + 59 + 1, toUInt8(1), toUInt8(0)) AS c16,
if(c16 = 1, pe15, toUInt64(0)) AS e16
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c15, e15,
       if(c15 = 1, toUInt8(15), prior_level) AS level_row,
       if(c15 = 1, e15, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c14) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc14,
lagInFrame(e14) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe14,
level_row AS prior_level, entry_row AS prior_entry,
if(pc14 = 1 AND m15 AND step_ts < pe14 + 59 + 1, toUInt8(1), toUInt8(0)) AS c15,
if(c15 = 1, pe14, toUInt64(0)) AS e15
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c14, e14,
       if(c14 = 1, toUInt8(14), prior_level) AS level_row,
       if(c14 = 1, e14, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c13) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc13,
lagInFrame(e13) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe13,
level_row AS prior_level, entry_row AS prior_entry,
if(pc13 = 1 AND m14 AND step_ts < pe13 + 59 + 1, toUInt8(1), toUInt8(0)) AS c14,
if(c14 = 1, pe13, toUInt64(0)) AS e14
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c13, e13,
       if(c13 = 1, toUInt8(13), prior_level) AS level_row,
       if(c13 = 1, e13, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c12) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc12,
lagInFrame(e12) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe12,
level_row AS prior_level, entry_row AS prior_entry,
if(pc12 = 1 AND m13 AND step_ts < pe12 + 59 + 1, toUInt8(1), toUInt8(0)) AS c13,
if(c13 = 1, pe12, toUInt64(0)) AS e13
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c12, e12,
       if(c12 = 1, toUInt8(12), prior_level) AS level_row,
       if(c12 = 1, e12, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c11) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc11,
lagInFrame(e11) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe11,
level_row AS prior_level, entry_row AS prior_entry,
if(pc11 = 1 AND m12 AND step_ts < pe11 + 59 + 1, toUInt8(1), toUInt8(0)) AS c12,
if(c12 = 1, pe11, toUInt64(0)) AS e12
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c11, e11,
       if(c11 = 1, toUInt8(11), prior_level) AS level_row,
       if(c11 = 1, e11, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c10) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc10,
lagInFrame(e10) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe10,
level_row AS prior_level, entry_row AS prior_entry,
if(pc10 = 1 AND m11 AND step_ts < pe10 + 59 + 1, toUInt8(1), toUInt8(0)) AS c11,
if(c11 = 1, pe10, toUInt64(0)) AS e11
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c10, e10,
       if(c10 = 1, toUInt8(10), prior_level) AS level_row,
       if(c10 = 1, e10, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c9) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc9,
lagInFrame(e9) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe9,
level_row AS prior_level, entry_row AS prior_entry,
if(pc9 = 1 AND m10 AND step_ts < pe9 + 59 + 1, toUInt8(1), toUInt8(0)) AS c10,
if(c10 = 1, pe9, toUInt64(0)) AS e10
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c9, e9,
       if(c9 = 1, toUInt8(9), prior_level) AS level_row,
       if(c9 = 1, e9, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c8) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc8,
lagInFrame(e8) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe8,
level_row AS prior_level, entry_row AS prior_entry,
if(pc8 = 1 AND m9 AND step_ts < pe8 + 59 + 1, toUInt8(1), toUInt8(0)) AS c9,
if(c9 = 1, pe8, toUInt64(0)) AS e9
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c8, e8,
       if(c8 = 1, toUInt8(8), prior_level) AS level_row,
       if(c8 = 1, e8, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c7) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc7,
lagInFrame(e7) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe7,
level_row AS prior_level, entry_row AS prior_entry,
if(pc7 = 1 AND m8 AND step_ts < pe7 + 59 + 1, toUInt8(1), toUInt8(0)) AS c8,
if(c8 = 1, pe7, toUInt64(0)) AS e8
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c7, e7,
       if(c7 = 1, toUInt8(7), prior_level) AS level_row,
       if(c7 = 1, e7, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c6) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc6,
lagInFrame(e6) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe6,
level_row AS prior_level, entry_row AS prior_entry,
if(pc6 = 1 AND m7 AND step_ts < pe6 + 59 + 1, toUInt8(1), toUInt8(0)) AS c7,
if(c7 = 1, pe6, toUInt64(0)) AS e7
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c6, e6,
       if(c6 = 1, toUInt8(6), prior_level) AS level_row,
       if(c6 = 1, e6, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c5) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc5,
lagInFrame(e5) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe5,
level_row AS prior_level, entry_row AS prior_entry,
if(pc5 = 1 AND m6 AND step_ts < pe5 + 59 + 1, toUInt8(1), toUInt8(0)) AS c6,
if(c6 = 1, pe5, toUInt64(0)) AS e6
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c5, e5,
       if(c5 = 1, toUInt8(5), prior_level) AS level_row,
       if(c5 = 1, e5, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c4) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc4,
lagInFrame(e4) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe4,
level_row AS prior_level, entry_row AS prior_entry,
if(pc4 = 1 AND m5 AND step_ts < pe4 + 59 + 1, toUInt8(1), toUInt8(0)) AS c5,
if(c5 = 1, pe4, toUInt64(0)) AS e5
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c4, e4,
       if(c4 = 1, toUInt8(4), prior_level) AS level_row,
       if(c4 = 1, e4, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c3) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc3,
lagInFrame(e3) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe3,
level_row AS prior_level, entry_row AS prior_entry,
if(pc3 = 1 AND m4 AND step_ts < pe3 + 59 + 1, toUInt8(1), toUInt8(0)) AS c4,
if(c4 = 1, pe3, toUInt64(0)) AS e4
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c3, e3,
       if(c3 = 1, toUInt8(3), prior_level) AS level_row,
       if(c3 = 1, e3, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c2) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc2,
lagInFrame(e2) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe2,
level_row AS prior_level, entry_row AS prior_entry,
if(pc2 = 1 AND m3 AND step_ts < pe2 + 59 + 1, toUInt8(1), toUInt8(0)) AS c3,
if(c3 = 1, pe2, toUInt64(0)) AS e3
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, c2, e2,
       if(c2 = 1, toUInt8(2), prior_level) AS level_row,
       if(c2 = 1, e2, prior_entry) AS entry_row
FROM (
SELECT *, lagInFrame(c1) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pc1,
lagInFrame(e1) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pe1,
level_row AS prior_level, entry_row AS prior_entry,
if(pc1 = 1 AND m2 AND step_ts < pe1 + 59 + 1, toUInt8(1), toUInt8(0)) AS c2,
if(c2 = 1, pe1, toUInt64(0)) AS e2
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, pos, toUInt8(m1) AS c1, if(m1, step_ts, toUInt64(0)) AS e1,
       toUInt8(m1) AS level_row, if(m1, step_ts, toUInt64(0)) AS entry_row
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, row_number() OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pos
FROM (
SELECT person, step_ts, uuid, (event='A') AS m1, (event='A') AS m2, (event='A') AS m3, (event='A') AS m4, (event='A') AS m5, (event='A') AS m6, (event='A') AS m7, (event='A') AS m8, (event='A') AS m9, (event='A') AS m10, (event='A') AS m11, (event='A') AS m12, (event='A') AS m13, (event='A') AS m14, (event='A') AS m15, (event='A') AS m16, (event='A') AS m17, (event='A') AS m18, (event='A') AS m19, (event='A') AS m20, (event='A') AS m21, (event='A') AS m22, (event='A') AS m23, (event='A') AS m24, (event='A') AS m25, (event='A') AS m26,
       if(m1, 1, toUInt8(0)) AS step_idx
FROM big ORDER BY person, step_ts, step_idx, uuid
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
SELECT 'BIG' AS kind, level, entry_ts, step_at[26] AS last, step_at[26] - entry_ts AS timing FROM big_actual;

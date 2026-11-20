CREATE TABLE e15k (person String, step_ts UInt64, uuid String, event String) ENGINE=Memory;
INSERT INTO e15k SELECT 'many', toUInt64(number), toString(number), 'A' FROM numbers(15000);
CREATE TABLE e150k (person String, step_ts UInt64, uuid String, event String) ENGINE=Memory;
INSERT INTO e150k SELECT 'many', toUInt64(number), toString(number), 'A' FROM numbers(150000);
CREATE TABLE e250k (person String, step_ts UInt64, uuid String, event String) ENGINE=Memory;
INSERT INTO e250k SELECT 'many', toUInt64(number), toString(number), 'A' FROM numbers(250000);
CREATE TABLE s15k ENGINE=Memory AS
SELECT person, level, entry_ts, arrayResize(arrayMap(x -> tupleElement(x,2), chain), 26, toUInt64(0)) AS step_at
FROM (
SELECT person, level, end_pos, entry_ts,
arraySort(x -> tupleElement(x,1), groupArray(tuple(pos, step_ts))) AS chain
FROM (
SELECT *, tupleElement(winner,1) AS end_pos, tupleElement(winner,2) AS entry_ts FROM (
SELECT *, max(level_row) OVER (PARTITION BY person) AS level,
argMin(tuple(pos, entry_row), tuple(-toInt64(level_row), pos)) OVER (PARTITION BY person) AS winner
FROM (
SELECT *, if(level_row = 0, toUInt64(0), arrayElement([t0, t1, t2, t3, t4, t5, t6, t7, t8, t9, t10, t11, t12, t13, t14, t15, t16, t17, t18, t19, t20, t21, t22, t23, t24, t25], level_row)) AS entry_row
FROM (
SELECT *, if(c1 = 1, toUInt8(1), if(c2 = 1, toUInt8(2), if(c3 = 1, toUInt8(3), if(c4 = 1, toUInt8(4), if(c5 = 1, toUInt8(5), if(c6 = 1, toUInt8(6), if(c7 = 1, toUInt8(7), if(c8 = 1, toUInt8(8), if(c9 = 1, toUInt8(9), if(c10 = 1, toUInt8(10), if(c11 = 1, toUInt8(11), if(c12 = 1, toUInt8(12), if(c13 = 1, toUInt8(13), if(c14 = 1, toUInt8(14), if(c15 = 1, toUInt8(15), if(c16 = 1, toUInt8(16), if(c17 = 1, toUInt8(17), if(c18 = 1, toUInt8(18), if(c19 = 1, toUInt8(19), if(c20 = 1, toUInt8(20), if(c21 = 1, toUInt8(21), if(c22 = 1, toUInt8(22), if(c23 = 1, toUInt8(23), if(c24 = 1, toUInt8(24), if(c25 = 1, toUInt8(25), if(c26 = 1, toUInt8(26), toUInt8(0))))))))))))))))))))))))))) AS level_row
FROM (
SELECT *, 
lagInFrame(step_ts, 0) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t0,
lagInFrame(step_ts, 1) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t1,
lagInFrame(step_ts, 2) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t2,
lagInFrame(step_ts, 3) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t3,
lagInFrame(step_ts, 4) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t4,
lagInFrame(step_ts, 5) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t5,
lagInFrame(step_ts, 6) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t6,
lagInFrame(step_ts, 7) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t7,
lagInFrame(step_ts, 8) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t8,
lagInFrame(step_ts, 9) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t9,
lagInFrame(step_ts, 10) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t10,
lagInFrame(step_ts, 11) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t11,
lagInFrame(step_ts, 12) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t12,
lagInFrame(step_ts, 13) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t13,
lagInFrame(step_ts, 14) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t14,
lagInFrame(step_ts, 15) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t15,
lagInFrame(step_ts, 16) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t16,
lagInFrame(step_ts, 17) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t17,
lagInFrame(step_ts, 18) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t18,
lagInFrame(step_ts, 19) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t19,
lagInFrame(step_ts, 20) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t20,
lagInFrame(step_ts, 21) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t21,
lagInFrame(step_ts, 22) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t22,
lagInFrame(step_ts, 23) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t23,
lagInFrame(step_ts, 24) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t24,
lagInFrame(step_ts, 25) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t25,
if(m1, toUInt8(1), toUInt8(0)) AS c1,
if(lagInFrame(m1, 1) = 1 AND m2 = 1 AND step_ts < lagInFrame(step_ts, 1) + 59 + 1, toUInt8(1), toUInt8(0)) AS c2,
if(lagInFrame(m1, 2) = 1 AND lagInFrame(m2, 1) = 1 AND m3 = 1 AND step_ts < lagInFrame(step_ts, 2) + 59 + 1, toUInt8(1), toUInt8(0)) AS c3,
if(lagInFrame(m1, 3) = 1 AND lagInFrame(m2, 2) = 1 AND lagInFrame(m3, 1) = 1 AND m4 = 1 AND step_ts < lagInFrame(step_ts, 3) + 59 + 1, toUInt8(1), toUInt8(0)) AS c4,
if(lagInFrame(m1, 4) = 1 AND lagInFrame(m2, 3) = 1 AND lagInFrame(m3, 2) = 1 AND lagInFrame(m4, 1) = 1 AND m5 = 1 AND step_ts < lagInFrame(step_ts, 4) + 59 + 1, toUInt8(1), toUInt8(0)) AS c5,
if(lagInFrame(m1, 5) = 1 AND lagInFrame(m2, 4) = 1 AND lagInFrame(m3, 3) = 1 AND lagInFrame(m4, 2) = 1 AND lagInFrame(m5, 1) = 1 AND m6 = 1 AND step_ts < lagInFrame(step_ts, 5) + 59 + 1, toUInt8(1), toUInt8(0)) AS c6,
if(lagInFrame(m1, 6) = 1 AND lagInFrame(m2, 5) = 1 AND lagInFrame(m3, 4) = 1 AND lagInFrame(m4, 3) = 1 AND lagInFrame(m5, 2) = 1 AND lagInFrame(m6, 1) = 1 AND m7 = 1 AND step_ts < lagInFrame(step_ts, 6) + 59 + 1, toUInt8(1), toUInt8(0)) AS c7,
if(lagInFrame(m1, 7) = 1 AND lagInFrame(m2, 6) = 1 AND lagInFrame(m3, 5) = 1 AND lagInFrame(m4, 4) = 1 AND lagInFrame(m5, 3) = 1 AND lagInFrame(m6, 2) = 1 AND lagInFrame(m7, 1) = 1 AND m8 = 1 AND step_ts < lagInFrame(step_ts, 7) + 59 + 1, toUInt8(1), toUInt8(0)) AS c8,
if(lagInFrame(m1, 8) = 1 AND lagInFrame(m2, 7) = 1 AND lagInFrame(m3, 6) = 1 AND lagInFrame(m4, 5) = 1 AND lagInFrame(m5, 4) = 1 AND lagInFrame(m6, 3) = 1 AND lagInFrame(m7, 2) = 1 AND lagInFrame(m8, 1) = 1 AND m9 = 1 AND step_ts < lagInFrame(step_ts, 8) + 59 + 1, toUInt8(1), toUInt8(0)) AS c9,
if(lagInFrame(m1, 9) = 1 AND lagInFrame(m2, 8) = 1 AND lagInFrame(m3, 7) = 1 AND lagInFrame(m4, 6) = 1 AND lagInFrame(m5, 5) = 1 AND lagInFrame(m6, 4) = 1 AND lagInFrame(m7, 3) = 1 AND lagInFrame(m8, 2) = 1 AND lagInFrame(m9, 1) = 1 AND m10 = 1 AND step_ts < lagInFrame(step_ts, 9) + 59 + 1, toUInt8(1), toUInt8(0)) AS c10,
if(lagInFrame(m1, 10) = 1 AND lagInFrame(m2, 9) = 1 AND lagInFrame(m3, 8) = 1 AND lagInFrame(m4, 7) = 1 AND lagInFrame(m5, 6) = 1 AND lagInFrame(m6, 5) = 1 AND lagInFrame(m7, 4) = 1 AND lagInFrame(m8, 3) = 1 AND lagInFrame(m9, 2) = 1 AND lagInFrame(m10, 1) = 1 AND m11 = 1 AND step_ts < lagInFrame(step_ts, 10) + 59 + 1, toUInt8(1), toUInt8(0)) AS c11,
if(lagInFrame(m1, 11) = 1 AND lagInFrame(m2, 10) = 1 AND lagInFrame(m3, 9) = 1 AND lagInFrame(m4, 8) = 1 AND lagInFrame(m5, 7) = 1 AND lagInFrame(m6, 6) = 1 AND lagInFrame(m7, 5) = 1 AND lagInFrame(m8, 4) = 1 AND lagInFrame(m9, 3) = 1 AND lagInFrame(m10, 2) = 1 AND lagInFrame(m11, 1) = 1 AND m12 = 1 AND step_ts < lagInFrame(step_ts, 11) + 59 + 1, toUInt8(1), toUInt8(0)) AS c12,
if(lagInFrame(m1, 12) = 1 AND lagInFrame(m2, 11) = 1 AND lagInFrame(m3, 10) = 1 AND lagInFrame(m4, 9) = 1 AND lagInFrame(m5, 8) = 1 AND lagInFrame(m6, 7) = 1 AND lagInFrame(m7, 6) = 1 AND lagInFrame(m8, 5) = 1 AND lagInFrame(m9, 4) = 1 AND lagInFrame(m10, 3) = 1 AND lagInFrame(m11, 2) = 1 AND lagInFrame(m12, 1) = 1 AND m13 = 1 AND step_ts < lagInFrame(step_ts, 12) + 59 + 1, toUInt8(1), toUInt8(0)) AS c13,
if(lagInFrame(m1, 13) = 1 AND lagInFrame(m2, 12) = 1 AND lagInFrame(m3, 11) = 1 AND lagInFrame(m4, 10) = 1 AND lagInFrame(m5, 9) = 1 AND lagInFrame(m6, 8) = 1 AND lagInFrame(m7, 7) = 1 AND lagInFrame(m8, 6) = 1 AND lagInFrame(m9, 5) = 1 AND lagInFrame(m10, 4) = 1 AND lagInFrame(m11, 3) = 1 AND lagInFrame(m12, 2) = 1 AND lagInFrame(m13, 1) = 1 AND m14 = 1 AND step_ts < lagInFrame(step_ts, 13) + 59 + 1, toUInt8(1), toUInt8(0)) AS c14,
if(lagInFrame(m1, 14) = 1 AND lagInFrame(m2, 13) = 1 AND lagInFrame(m3, 12) = 1 AND lagInFrame(m4, 11) = 1 AND lagInFrame(m5, 10) = 1 AND lagInFrame(m6, 9) = 1 AND lagInFrame(m7, 8) = 1 AND lagInFrame(m8, 7) = 1 AND lagInFrame(m9, 6) = 1 AND lagInFrame(m10, 5) = 1 AND lagInFrame(m11, 4) = 1 AND lagInFrame(m12, 3) = 1 AND lagInFrame(m13, 2) = 1 AND lagInFrame(m14, 1) = 1 AND m15 = 1 AND step_ts < lagInFrame(step_ts, 14) + 59 + 1, toUInt8(1), toUInt8(0)) AS c15,
if(lagInFrame(m1, 15) = 1 AND lagInFrame(m2, 14) = 1 AND lagInFrame(m3, 13) = 1 AND lagInFrame(m4, 12) = 1 AND lagInFrame(m5, 11) = 1 AND lagInFrame(m6, 10) = 1 AND lagInFrame(m7, 9) = 1 AND lagInFrame(m8, 8) = 1 AND lagInFrame(m9, 7) = 1 AND lagInFrame(m10, 6) = 1 AND lagInFrame(m11, 5) = 1 AND lagInFrame(m12, 4) = 1 AND lagInFrame(m13, 3) = 1 AND lagInFrame(m14, 2) = 1 AND lagInFrame(m15, 1) = 1 AND m16 = 1 AND step_ts < lagInFrame(step_ts, 15) + 59 + 1, toUInt8(1), toUInt8(0)) AS c16,
if(lagInFrame(m1, 16) = 1 AND lagInFrame(m2, 15) = 1 AND lagInFrame(m3, 14) = 1 AND lagInFrame(m4, 13) = 1 AND lagInFrame(m5, 12) = 1 AND lagInFrame(m6, 11) = 1 AND lagInFrame(m7, 10) = 1 AND lagInFrame(m8, 9) = 1 AND lagInFrame(m9, 8) = 1 AND lagInFrame(m10, 7) = 1 AND lagInFrame(m11, 6) = 1 AND lagInFrame(m12, 5) = 1 AND lagInFrame(m13, 4) = 1 AND lagInFrame(m14, 3) = 1 AND lagInFrame(m15, 2) = 1 AND lagInFrame(m16, 1) = 1 AND m17 = 1 AND step_ts < lagInFrame(step_ts, 16) + 59 + 1, toUInt8(1), toUInt8(0)) AS c17,
if(lagInFrame(m1, 17) = 1 AND lagInFrame(m2, 16) = 1 AND lagInFrame(m3, 15) = 1 AND lagInFrame(m4, 14) = 1 AND lagInFrame(m5, 13) = 1 AND lagInFrame(m6, 12) = 1 AND lagInFrame(m7, 11) = 1 AND lagInFrame(m8, 10) = 1 AND lagInFrame(m9, 9) = 1 AND lagInFrame(m10, 8) = 1 AND lagInFrame(m11, 7) = 1 AND lagInFrame(m12, 6) = 1 AND lagInFrame(m13, 5) = 1 AND lagInFrame(m14, 4) = 1 AND lagInFrame(m15, 3) = 1 AND lagInFrame(m16, 2) = 1 AND lagInFrame(m17, 1) = 1 AND m18 = 1 AND step_ts < lagInFrame(step_ts, 17) + 59 + 1, toUInt8(1), toUInt8(0)) AS c18,
if(lagInFrame(m1, 18) = 1 AND lagInFrame(m2, 17) = 1 AND lagInFrame(m3, 16) = 1 AND lagInFrame(m4, 15) = 1 AND lagInFrame(m5, 14) = 1 AND lagInFrame(m6, 13) = 1 AND lagInFrame(m7, 12) = 1 AND lagInFrame(m8, 11) = 1 AND lagInFrame(m9, 10) = 1 AND lagInFrame(m10, 9) = 1 AND lagInFrame(m11, 8) = 1 AND lagInFrame(m12, 7) = 1 AND lagInFrame(m13, 6) = 1 AND lagInFrame(m14, 5) = 1 AND lagInFrame(m15, 4) = 1 AND lagInFrame(m16, 3) = 1 AND lagInFrame(m17, 2) = 1 AND lagInFrame(m18, 1) = 1 AND m19 = 1 AND step_ts < lagInFrame(step_ts, 18) + 59 + 1, toUInt8(1), toUInt8(0)) AS c19,
if(lagInFrame(m1, 19) = 1 AND lagInFrame(m2, 18) = 1 AND lagInFrame(m3, 17) = 1 AND lagInFrame(m4, 16) = 1 AND lagInFrame(m5, 15) = 1 AND lagInFrame(m6, 14) = 1 AND lagInFrame(m7, 13) = 1 AND lagInFrame(m8, 12) = 1 AND lagInFrame(m9, 11) = 1 AND lagInFrame(m10, 10) = 1 AND lagInFrame(m11, 9) = 1 AND lagInFrame(m12, 8) = 1 AND lagInFrame(m13, 7) = 1 AND lagInFrame(m14, 6) = 1 AND lagInFrame(m15, 5) = 1 AND lagInFrame(m16, 4) = 1 AND lagInFrame(m17, 3) = 1 AND lagInFrame(m18, 2) = 1 AND lagInFrame(m19, 1) = 1 AND m20 = 1 AND step_ts < lagInFrame(step_ts, 19) + 59 + 1, toUInt8(1), toUInt8(0)) AS c20,
if(lagInFrame(m1, 20) = 1 AND lagInFrame(m2, 19) = 1 AND lagInFrame(m3, 18) = 1 AND lagInFrame(m4, 17) = 1 AND lagInFrame(m5, 16) = 1 AND lagInFrame(m6, 15) = 1 AND lagInFrame(m7, 14) = 1 AND lagInFrame(m8, 13) = 1 AND lagInFrame(m9, 12) = 1 AND lagInFrame(m10, 11) = 1 AND lagInFrame(m11, 10) = 1 AND lagInFrame(m12, 9) = 1 AND lagInFrame(m13, 8) = 1 AND lagInFrame(m14, 7) = 1 AND lagInFrame(m15, 6) = 1 AND lagInFrame(m16, 5) = 1 AND lagInFrame(m17, 4) = 1 AND lagInFrame(m18, 3) = 1 AND lagInFrame(m19, 2) = 1 AND lagInFrame(m20, 1) = 1 AND m21 = 1 AND step_ts < lagInFrame(step_ts, 20) + 59 + 1, toUInt8(1), toUInt8(0)) AS c21,
if(lagInFrame(m1, 21) = 1 AND lagInFrame(m2, 20) = 1 AND lagInFrame(m3, 19) = 1 AND lagInFrame(m4, 18) = 1 AND lagInFrame(m5, 17) = 1 AND lagInFrame(m6, 16) = 1 AND lagInFrame(m7, 15) = 1 AND lagInFrame(m8, 14) = 1 AND lagInFrame(m9, 13) = 1 AND lagInFrame(m10, 12) = 1 AND lagInFrame(m11, 11) = 1 AND lagInFrame(m12, 10) = 1 AND lagInFrame(m13, 9) = 1 AND lagInFrame(m14, 8) = 1 AND lagInFrame(m15, 7) = 1 AND lagInFrame(m16, 6) = 1 AND lagInFrame(m17, 5) = 1 AND lagInFrame(m18, 4) = 1 AND lagInFrame(m19, 3) = 1 AND lagInFrame(m20, 2) = 1 AND lagInFrame(m21, 1) = 1 AND m22 = 1 AND step_ts < lagInFrame(step_ts, 21) + 59 + 1, toUInt8(1), toUInt8(0)) AS c22,
if(lagInFrame(m1, 22) = 1 AND lagInFrame(m2, 21) = 1 AND lagInFrame(m3, 20) = 1 AND lagInFrame(m4, 19) = 1 AND lagInFrame(m5, 18) = 1 AND lagInFrame(m6, 17) = 1 AND lagInFrame(m7, 16) = 1 AND lagInFrame(m8, 15) = 1 AND lagInFrame(m9, 14) = 1 AND lagInFrame(m10, 13) = 1 AND lagInFrame(m11, 12) = 1 AND lagInFrame(m12, 11) = 1 AND lagInFrame(m13, 10) = 1 AND lagInFrame(m14, 9) = 1 AND lagInFrame(m15, 8) = 1 AND lagInFrame(m16, 7) = 1 AND lagInFrame(m17, 6) = 1 AND lagInFrame(m18, 5) = 1 AND lagInFrame(m19, 4) = 1 AND lagInFrame(m20, 3) = 1 AND lagInFrame(m21, 2) = 1 AND lagInFrame(m22, 1) = 1 AND m23 = 1 AND step_ts < lagInFrame(step_ts, 22) + 59 + 1, toUInt8(1), toUInt8(0)) AS c23,
if(lagInFrame(m1, 23) = 1 AND lagInFrame(m2, 22) = 1 AND lagInFrame(m3, 21) = 1 AND lagInFrame(m4, 20) = 1 AND lagInFrame(m5, 19) = 1 AND lagInFrame(m6, 18) = 1 AND lagInFrame(m7, 17) = 1 AND lagInFrame(m8, 16) = 1 AND lagInFrame(m9, 15) = 1 AND lagInFrame(m10, 14) = 1 AND lagInFrame(m11, 13) = 1 AND lagInFrame(m12, 12) = 1 AND lagInFrame(m13, 11) = 1 AND lagInFrame(m14, 10) = 1 AND lagInFrame(m15, 9) = 1 AND lagInFrame(m16, 8) = 1 AND lagInFrame(m17, 7) = 1 AND lagInFrame(m18, 6) = 1 AND lagInFrame(m19, 5) = 1 AND lagInFrame(m20, 4) = 1 AND lagInFrame(m21, 3) = 1 AND lagInFrame(m22, 2) = 1 AND lagInFrame(m23, 1) = 1 AND m24 = 1 AND step_ts < lagInFrame(step_ts, 23) + 59 + 1, toUInt8(1), toUInt8(0)) AS c24,
if(lagInFrame(m1, 24) = 1 AND lagInFrame(m2, 23) = 1 AND lagInFrame(m3, 22) = 1 AND lagInFrame(m4, 21) = 1 AND lagInFrame(m5, 20) = 1 AND lagInFrame(m6, 19) = 1 AND lagInFrame(m7, 18) = 1 AND lagInFrame(m8, 17) = 1 AND lagInFrame(m9, 16) = 1 AND lagInFrame(m10, 15) = 1 AND lagInFrame(m11, 14) = 1 AND lagInFrame(m12, 13) = 1 AND lagInFrame(m13, 12) = 1 AND lagInFrame(m14, 11) = 1 AND lagInFrame(m15, 10) = 1 AND lagInFrame(m16, 9) = 1 AND lagInFrame(m17, 8) = 1 AND lagInFrame(m18, 7) = 1 AND lagInFrame(m19, 6) = 1 AND lagInFrame(m20, 5) = 1 AND lagInFrame(m21, 4) = 1 AND lagInFrame(m22, 3) = 1 AND lagInFrame(m23, 2) = 1 AND lagInFrame(m24, 1) = 1 AND m25 = 1 AND step_ts < lagInFrame(step_ts, 24) + 59 + 1, toUInt8(1), toUInt8(0)) AS c25,
if(lagInFrame(m1, 25) = 1 AND lagInFrame(m2, 24) = 1 AND lagInFrame(m3, 23) = 1 AND lagInFrame(m4, 22) = 1 AND lagInFrame(m5, 21) = 1 AND lagInFrame(m6, 20) = 1 AND lagInFrame(m7, 19) = 1 AND lagInFrame(m8, 18) = 1 AND lagInFrame(m9, 17) = 1 AND lagInFrame(m10, 16) = 1 AND lagInFrame(m11, 15) = 1 AND lagInFrame(m12, 14) = 1 AND lagInFrame(m13, 13) = 1 AND lagInFrame(m14, 12) = 1 AND lagInFrame(m15, 11) = 1 AND lagInFrame(m16, 10) = 1 AND lagInFrame(m17, 9) = 1 AND lagInFrame(m18, 8) = 1 AND lagInFrame(m19, 7) = 1 AND lagInFrame(m20, 6) = 1 AND lagInFrame(m21, 5) = 1 AND lagInFrame(m22, 4) = 1 AND lagInFrame(m23, 3) = 1 AND lagInFrame(m24, 2) = 1 AND lagInFrame(m25, 1) = 1 AND m26 = 1 AND step_ts < lagInFrame(step_ts, 25) + 59 + 1, toUInt8(1), toUInt8(0)) AS c26
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, row_number() OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pos
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, if(m1, 1, toUInt8(0)) AS step_idx
FROM (
SELECT person, step_ts, uuid, (event='A') AS m1, (event='A') AS m2, (event='A') AS m3, (event='A') AS m4, (event='A') AS m5, (event='A') AS m6, (event='A') AS m7, (event='A') AS m8, (event='A') AS m9, (event='A') AS m10, (event='A') AS m11, (event='A') AS m12, (event='A') AS m13, (event='A') AS m14, (event='A') AS m15, (event='A') AS m16, (event='A') AS m17, (event='A') AS m18, (event='A') AS m19, (event='A') AS m20, (event='A') AS m21, (event='A') AS m22, (event='A') AS m23, (event='A') AS m24, (event='A') AS m25, (event='A') AS m26
FROM e15k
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
CREATE TABLE s150k ENGINE=Memory AS
SELECT person, level, entry_ts, arrayResize(arrayMap(x -> tupleElement(x,2), chain), 26, toUInt64(0)) AS step_at
FROM (
SELECT person, level, end_pos, entry_ts,
arraySort(x -> tupleElement(x,1), groupArray(tuple(pos, step_ts))) AS chain
FROM (
SELECT *, tupleElement(winner,1) AS end_pos, tupleElement(winner,2) AS entry_ts FROM (
SELECT *, max(level_row) OVER (PARTITION BY person) AS level,
argMin(tuple(pos, entry_row), tuple(-toInt64(level_row), pos)) OVER (PARTITION BY person) AS winner
FROM (
SELECT *, if(level_row = 0, toUInt64(0), arrayElement([t0, t1, t2, t3, t4, t5, t6, t7, t8, t9, t10, t11, t12, t13, t14, t15, t16, t17, t18, t19, t20, t21, t22, t23, t24, t25], level_row)) AS entry_row
FROM (
SELECT *, if(c1 = 1, toUInt8(1), if(c2 = 1, toUInt8(2), if(c3 = 1, toUInt8(3), if(c4 = 1, toUInt8(4), if(c5 = 1, toUInt8(5), if(c6 = 1, toUInt8(6), if(c7 = 1, toUInt8(7), if(c8 = 1, toUInt8(8), if(c9 = 1, toUInt8(9), if(c10 = 1, toUInt8(10), if(c11 = 1, toUInt8(11), if(c12 = 1, toUInt8(12), if(c13 = 1, toUInt8(13), if(c14 = 1, toUInt8(14), if(c15 = 1, toUInt8(15), if(c16 = 1, toUInt8(16), if(c17 = 1, toUInt8(17), if(c18 = 1, toUInt8(18), if(c19 = 1, toUInt8(19), if(c20 = 1, toUInt8(20), if(c21 = 1, toUInt8(21), if(c22 = 1, toUInt8(22), if(c23 = 1, toUInt8(23), if(c24 = 1, toUInt8(24), if(c25 = 1, toUInt8(25), if(c26 = 1, toUInt8(26), toUInt8(0))))))))))))))))))))))))))) AS level_row
FROM (
SELECT *, 
lagInFrame(step_ts, 0) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t0,
lagInFrame(step_ts, 1) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t1,
lagInFrame(step_ts, 2) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t2,
lagInFrame(step_ts, 3) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t3,
lagInFrame(step_ts, 4) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t4,
lagInFrame(step_ts, 5) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t5,
lagInFrame(step_ts, 6) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t6,
lagInFrame(step_ts, 7) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t7,
lagInFrame(step_ts, 8) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t8,
lagInFrame(step_ts, 9) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t9,
lagInFrame(step_ts, 10) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t10,
lagInFrame(step_ts, 11) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t11,
lagInFrame(step_ts, 12) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t12,
lagInFrame(step_ts, 13) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t13,
lagInFrame(step_ts, 14) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t14,
lagInFrame(step_ts, 15) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t15,
lagInFrame(step_ts, 16) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t16,
lagInFrame(step_ts, 17) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t17,
lagInFrame(step_ts, 18) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t18,
lagInFrame(step_ts, 19) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t19,
lagInFrame(step_ts, 20) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t20,
lagInFrame(step_ts, 21) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t21,
lagInFrame(step_ts, 22) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t22,
lagInFrame(step_ts, 23) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t23,
lagInFrame(step_ts, 24) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t24,
lagInFrame(step_ts, 25) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t25,
if(m1, toUInt8(1), toUInt8(0)) AS c1,
if(lagInFrame(m1, 1) = 1 AND m2 = 1 AND step_ts < lagInFrame(step_ts, 1) + 59 + 1, toUInt8(1), toUInt8(0)) AS c2,
if(lagInFrame(m1, 2) = 1 AND lagInFrame(m2, 1) = 1 AND m3 = 1 AND step_ts < lagInFrame(step_ts, 2) + 59 + 1, toUInt8(1), toUInt8(0)) AS c3,
if(lagInFrame(m1, 3) = 1 AND lagInFrame(m2, 2) = 1 AND lagInFrame(m3, 1) = 1 AND m4 = 1 AND step_ts < lagInFrame(step_ts, 3) + 59 + 1, toUInt8(1), toUInt8(0)) AS c4,
if(lagInFrame(m1, 4) = 1 AND lagInFrame(m2, 3) = 1 AND lagInFrame(m3, 2) = 1 AND lagInFrame(m4, 1) = 1 AND m5 = 1 AND step_ts < lagInFrame(step_ts, 4) + 59 + 1, toUInt8(1), toUInt8(0)) AS c5,
if(lagInFrame(m1, 5) = 1 AND lagInFrame(m2, 4) = 1 AND lagInFrame(m3, 3) = 1 AND lagInFrame(m4, 2) = 1 AND lagInFrame(m5, 1) = 1 AND m6 = 1 AND step_ts < lagInFrame(step_ts, 5) + 59 + 1, toUInt8(1), toUInt8(0)) AS c6,
if(lagInFrame(m1, 6) = 1 AND lagInFrame(m2, 5) = 1 AND lagInFrame(m3, 4) = 1 AND lagInFrame(m4, 3) = 1 AND lagInFrame(m5, 2) = 1 AND lagInFrame(m6, 1) = 1 AND m7 = 1 AND step_ts < lagInFrame(step_ts, 6) + 59 + 1, toUInt8(1), toUInt8(0)) AS c7,
if(lagInFrame(m1, 7) = 1 AND lagInFrame(m2, 6) = 1 AND lagInFrame(m3, 5) = 1 AND lagInFrame(m4, 4) = 1 AND lagInFrame(m5, 3) = 1 AND lagInFrame(m6, 2) = 1 AND lagInFrame(m7, 1) = 1 AND m8 = 1 AND step_ts < lagInFrame(step_ts, 7) + 59 + 1, toUInt8(1), toUInt8(0)) AS c8,
if(lagInFrame(m1, 8) = 1 AND lagInFrame(m2, 7) = 1 AND lagInFrame(m3, 6) = 1 AND lagInFrame(m4, 5) = 1 AND lagInFrame(m5, 4) = 1 AND lagInFrame(m6, 3) = 1 AND lagInFrame(m7, 2) = 1 AND lagInFrame(m8, 1) = 1 AND m9 = 1 AND step_ts < lagInFrame(step_ts, 8) + 59 + 1, toUInt8(1), toUInt8(0)) AS c9,
if(lagInFrame(m1, 9) = 1 AND lagInFrame(m2, 8) = 1 AND lagInFrame(m3, 7) = 1 AND lagInFrame(m4, 6) = 1 AND lagInFrame(m5, 5) = 1 AND lagInFrame(m6, 4) = 1 AND lagInFrame(m7, 3) = 1 AND lagInFrame(m8, 2) = 1 AND lagInFrame(m9, 1) = 1 AND m10 = 1 AND step_ts < lagInFrame(step_ts, 9) + 59 + 1, toUInt8(1), toUInt8(0)) AS c10,
if(lagInFrame(m1, 10) = 1 AND lagInFrame(m2, 9) = 1 AND lagInFrame(m3, 8) = 1 AND lagInFrame(m4, 7) = 1 AND lagInFrame(m5, 6) = 1 AND lagInFrame(m6, 5) = 1 AND lagInFrame(m7, 4) = 1 AND lagInFrame(m8, 3) = 1 AND lagInFrame(m9, 2) = 1 AND lagInFrame(m10, 1) = 1 AND m11 = 1 AND step_ts < lagInFrame(step_ts, 10) + 59 + 1, toUInt8(1), toUInt8(0)) AS c11,
if(lagInFrame(m1, 11) = 1 AND lagInFrame(m2, 10) = 1 AND lagInFrame(m3, 9) = 1 AND lagInFrame(m4, 8) = 1 AND lagInFrame(m5, 7) = 1 AND lagInFrame(m6, 6) = 1 AND lagInFrame(m7, 5) = 1 AND lagInFrame(m8, 4) = 1 AND lagInFrame(m9, 3) = 1 AND lagInFrame(m10, 2) = 1 AND lagInFrame(m11, 1) = 1 AND m12 = 1 AND step_ts < lagInFrame(step_ts, 11) + 59 + 1, toUInt8(1), toUInt8(0)) AS c12,
if(lagInFrame(m1, 12) = 1 AND lagInFrame(m2, 11) = 1 AND lagInFrame(m3, 10) = 1 AND lagInFrame(m4, 9) = 1 AND lagInFrame(m5, 8) = 1 AND lagInFrame(m6, 7) = 1 AND lagInFrame(m7, 6) = 1 AND lagInFrame(m8, 5) = 1 AND lagInFrame(m9, 4) = 1 AND lagInFrame(m10, 3) = 1 AND lagInFrame(m11, 2) = 1 AND lagInFrame(m12, 1) = 1 AND m13 = 1 AND step_ts < lagInFrame(step_ts, 12) + 59 + 1, toUInt8(1), toUInt8(0)) AS c13,
if(lagInFrame(m1, 13) = 1 AND lagInFrame(m2, 12) = 1 AND lagInFrame(m3, 11) = 1 AND lagInFrame(m4, 10) = 1 AND lagInFrame(m5, 9) = 1 AND lagInFrame(m6, 8) = 1 AND lagInFrame(m7, 7) = 1 AND lagInFrame(m8, 6) = 1 AND lagInFrame(m9, 5) = 1 AND lagInFrame(m10, 4) = 1 AND lagInFrame(m11, 3) = 1 AND lagInFrame(m12, 2) = 1 AND lagInFrame(m13, 1) = 1 AND m14 = 1 AND step_ts < lagInFrame(step_ts, 13) + 59 + 1, toUInt8(1), toUInt8(0)) AS c14,
if(lagInFrame(m1, 14) = 1 AND lagInFrame(m2, 13) = 1 AND lagInFrame(m3, 12) = 1 AND lagInFrame(m4, 11) = 1 AND lagInFrame(m5, 10) = 1 AND lagInFrame(m6, 9) = 1 AND lagInFrame(m7, 8) = 1 AND lagInFrame(m8, 7) = 1 AND lagInFrame(m9, 6) = 1 AND lagInFrame(m10, 5) = 1 AND lagInFrame(m11, 4) = 1 AND lagInFrame(m12, 3) = 1 AND lagInFrame(m13, 2) = 1 AND lagInFrame(m14, 1) = 1 AND m15 = 1 AND step_ts < lagInFrame(step_ts, 14) + 59 + 1, toUInt8(1), toUInt8(0)) AS c15,
if(lagInFrame(m1, 15) = 1 AND lagInFrame(m2, 14) = 1 AND lagInFrame(m3, 13) = 1 AND lagInFrame(m4, 12) = 1 AND lagInFrame(m5, 11) = 1 AND lagInFrame(m6, 10) = 1 AND lagInFrame(m7, 9) = 1 AND lagInFrame(m8, 8) = 1 AND lagInFrame(m9, 7) = 1 AND lagInFrame(m10, 6) = 1 AND lagInFrame(m11, 5) = 1 AND lagInFrame(m12, 4) = 1 AND lagInFrame(m13, 3) = 1 AND lagInFrame(m14, 2) = 1 AND lagInFrame(m15, 1) = 1 AND m16 = 1 AND step_ts < lagInFrame(step_ts, 15) + 59 + 1, toUInt8(1), toUInt8(0)) AS c16,
if(lagInFrame(m1, 16) = 1 AND lagInFrame(m2, 15) = 1 AND lagInFrame(m3, 14) = 1 AND lagInFrame(m4, 13) = 1 AND lagInFrame(m5, 12) = 1 AND lagInFrame(m6, 11) = 1 AND lagInFrame(m7, 10) = 1 AND lagInFrame(m8, 9) = 1 AND lagInFrame(m9, 8) = 1 AND lagInFrame(m10, 7) = 1 AND lagInFrame(m11, 6) = 1 AND lagInFrame(m12, 5) = 1 AND lagInFrame(m13, 4) = 1 AND lagInFrame(m14, 3) = 1 AND lagInFrame(m15, 2) = 1 AND lagInFrame(m16, 1) = 1 AND m17 = 1 AND step_ts < lagInFrame(step_ts, 16) + 59 + 1, toUInt8(1), toUInt8(0)) AS c17,
if(lagInFrame(m1, 17) = 1 AND lagInFrame(m2, 16) = 1 AND lagInFrame(m3, 15) = 1 AND lagInFrame(m4, 14) = 1 AND lagInFrame(m5, 13) = 1 AND lagInFrame(m6, 12) = 1 AND lagInFrame(m7, 11) = 1 AND lagInFrame(m8, 10) = 1 AND lagInFrame(m9, 9) = 1 AND lagInFrame(m10, 8) = 1 AND lagInFrame(m11, 7) = 1 AND lagInFrame(m12, 6) = 1 AND lagInFrame(m13, 5) = 1 AND lagInFrame(m14, 4) = 1 AND lagInFrame(m15, 3) = 1 AND lagInFrame(m16, 2) = 1 AND lagInFrame(m17, 1) = 1 AND m18 = 1 AND step_ts < lagInFrame(step_ts, 17) + 59 + 1, toUInt8(1), toUInt8(0)) AS c18,
if(lagInFrame(m1, 18) = 1 AND lagInFrame(m2, 17) = 1 AND lagInFrame(m3, 16) = 1 AND lagInFrame(m4, 15) = 1 AND lagInFrame(m5, 14) = 1 AND lagInFrame(m6, 13) = 1 AND lagInFrame(m7, 12) = 1 AND lagInFrame(m8, 11) = 1 AND lagInFrame(m9, 10) = 1 AND lagInFrame(m10, 9) = 1 AND lagInFrame(m11, 8) = 1 AND lagInFrame(m12, 7) = 1 AND lagInFrame(m13, 6) = 1 AND lagInFrame(m14, 5) = 1 AND lagInFrame(m15, 4) = 1 AND lagInFrame(m16, 3) = 1 AND lagInFrame(m17, 2) = 1 AND lagInFrame(m18, 1) = 1 AND m19 = 1 AND step_ts < lagInFrame(step_ts, 18) + 59 + 1, toUInt8(1), toUInt8(0)) AS c19,
if(lagInFrame(m1, 19) = 1 AND lagInFrame(m2, 18) = 1 AND lagInFrame(m3, 17) = 1 AND lagInFrame(m4, 16) = 1 AND lagInFrame(m5, 15) = 1 AND lagInFrame(m6, 14) = 1 AND lagInFrame(m7, 13) = 1 AND lagInFrame(m8, 12) = 1 AND lagInFrame(m9, 11) = 1 AND lagInFrame(m10, 10) = 1 AND lagInFrame(m11, 9) = 1 AND lagInFrame(m12, 8) = 1 AND lagInFrame(m13, 7) = 1 AND lagInFrame(m14, 6) = 1 AND lagInFrame(m15, 5) = 1 AND lagInFrame(m16, 4) = 1 AND lagInFrame(m17, 3) = 1 AND lagInFrame(m18, 2) = 1 AND lagInFrame(m19, 1) = 1 AND m20 = 1 AND step_ts < lagInFrame(step_ts, 19) + 59 + 1, toUInt8(1), toUInt8(0)) AS c20,
if(lagInFrame(m1, 20) = 1 AND lagInFrame(m2, 19) = 1 AND lagInFrame(m3, 18) = 1 AND lagInFrame(m4, 17) = 1 AND lagInFrame(m5, 16) = 1 AND lagInFrame(m6, 15) = 1 AND lagInFrame(m7, 14) = 1 AND lagInFrame(m8, 13) = 1 AND lagInFrame(m9, 12) = 1 AND lagInFrame(m10, 11) = 1 AND lagInFrame(m11, 10) = 1 AND lagInFrame(m12, 9) = 1 AND lagInFrame(m13, 8) = 1 AND lagInFrame(m14, 7) = 1 AND lagInFrame(m15, 6) = 1 AND lagInFrame(m16, 5) = 1 AND lagInFrame(m17, 4) = 1 AND lagInFrame(m18, 3) = 1 AND lagInFrame(m19, 2) = 1 AND lagInFrame(m20, 1) = 1 AND m21 = 1 AND step_ts < lagInFrame(step_ts, 20) + 59 + 1, toUInt8(1), toUInt8(0)) AS c21,
if(lagInFrame(m1, 21) = 1 AND lagInFrame(m2, 20) = 1 AND lagInFrame(m3, 19) = 1 AND lagInFrame(m4, 18) = 1 AND lagInFrame(m5, 17) = 1 AND lagInFrame(m6, 16) = 1 AND lagInFrame(m7, 15) = 1 AND lagInFrame(m8, 14) = 1 AND lagInFrame(m9, 13) = 1 AND lagInFrame(m10, 12) = 1 AND lagInFrame(m11, 11) = 1 AND lagInFrame(m12, 10) = 1 AND lagInFrame(m13, 9) = 1 AND lagInFrame(m14, 8) = 1 AND lagInFrame(m15, 7) = 1 AND lagInFrame(m16, 6) = 1 AND lagInFrame(m17, 5) = 1 AND lagInFrame(m18, 4) = 1 AND lagInFrame(m19, 3) = 1 AND lagInFrame(m20, 2) = 1 AND lagInFrame(m21, 1) = 1 AND m22 = 1 AND step_ts < lagInFrame(step_ts, 21) + 59 + 1, toUInt8(1), toUInt8(0)) AS c22,
if(lagInFrame(m1, 22) = 1 AND lagInFrame(m2, 21) = 1 AND lagInFrame(m3, 20) = 1 AND lagInFrame(m4, 19) = 1 AND lagInFrame(m5, 18) = 1 AND lagInFrame(m6, 17) = 1 AND lagInFrame(m7, 16) = 1 AND lagInFrame(m8, 15) = 1 AND lagInFrame(m9, 14) = 1 AND lagInFrame(m10, 13) = 1 AND lagInFrame(m11, 12) = 1 AND lagInFrame(m12, 11) = 1 AND lagInFrame(m13, 10) = 1 AND lagInFrame(m14, 9) = 1 AND lagInFrame(m15, 8) = 1 AND lagInFrame(m16, 7) = 1 AND lagInFrame(m17, 6) = 1 AND lagInFrame(m18, 5) = 1 AND lagInFrame(m19, 4) = 1 AND lagInFrame(m20, 3) = 1 AND lagInFrame(m21, 2) = 1 AND lagInFrame(m22, 1) = 1 AND m23 = 1 AND step_ts < lagInFrame(step_ts, 22) + 59 + 1, toUInt8(1), toUInt8(0)) AS c23,
if(lagInFrame(m1, 23) = 1 AND lagInFrame(m2, 22) = 1 AND lagInFrame(m3, 21) = 1 AND lagInFrame(m4, 20) = 1 AND lagInFrame(m5, 19) = 1 AND lagInFrame(m6, 18) = 1 AND lagInFrame(m7, 17) = 1 AND lagInFrame(m8, 16) = 1 AND lagInFrame(m9, 15) = 1 AND lagInFrame(m10, 14) = 1 AND lagInFrame(m11, 13) = 1 AND lagInFrame(m12, 12) = 1 AND lagInFrame(m13, 11) = 1 AND lagInFrame(m14, 10) = 1 AND lagInFrame(m15, 9) = 1 AND lagInFrame(m16, 8) = 1 AND lagInFrame(m17, 7) = 1 AND lagInFrame(m18, 6) = 1 AND lagInFrame(m19, 5) = 1 AND lagInFrame(m20, 4) = 1 AND lagInFrame(m21, 3) = 1 AND lagInFrame(m22, 2) = 1 AND lagInFrame(m23, 1) = 1 AND m24 = 1 AND step_ts < lagInFrame(step_ts, 23) + 59 + 1, toUInt8(1), toUInt8(0)) AS c24,
if(lagInFrame(m1, 24) = 1 AND lagInFrame(m2, 23) = 1 AND lagInFrame(m3, 22) = 1 AND lagInFrame(m4, 21) = 1 AND lagInFrame(m5, 20) = 1 AND lagInFrame(m6, 19) = 1 AND lagInFrame(m7, 18) = 1 AND lagInFrame(m8, 17) = 1 AND lagInFrame(m9, 16) = 1 AND lagInFrame(m10, 15) = 1 AND lagInFrame(m11, 14) = 1 AND lagInFrame(m12, 13) = 1 AND lagInFrame(m13, 12) = 1 AND lagInFrame(m14, 11) = 1 AND lagInFrame(m15, 10) = 1 AND lagInFrame(m16, 9) = 1 AND lagInFrame(m17, 8) = 1 AND lagInFrame(m18, 7) = 1 AND lagInFrame(m19, 6) = 1 AND lagInFrame(m20, 5) = 1 AND lagInFrame(m21, 4) = 1 AND lagInFrame(m22, 3) = 1 AND lagInFrame(m23, 2) = 1 AND lagInFrame(m24, 1) = 1 AND m25 = 1 AND step_ts < lagInFrame(step_ts, 24) + 59 + 1, toUInt8(1), toUInt8(0)) AS c25,
if(lagInFrame(m1, 25) = 1 AND lagInFrame(m2, 24) = 1 AND lagInFrame(m3, 23) = 1 AND lagInFrame(m4, 22) = 1 AND lagInFrame(m5, 21) = 1 AND lagInFrame(m6, 20) = 1 AND lagInFrame(m7, 19) = 1 AND lagInFrame(m8, 18) = 1 AND lagInFrame(m9, 17) = 1 AND lagInFrame(m10, 16) = 1 AND lagInFrame(m11, 15) = 1 AND lagInFrame(m12, 14) = 1 AND lagInFrame(m13, 13) = 1 AND lagInFrame(m14, 12) = 1 AND lagInFrame(m15, 11) = 1 AND lagInFrame(m16, 10) = 1 AND lagInFrame(m17, 9) = 1 AND lagInFrame(m18, 8) = 1 AND lagInFrame(m19, 7) = 1 AND lagInFrame(m20, 6) = 1 AND lagInFrame(m21, 5) = 1 AND lagInFrame(m22, 4) = 1 AND lagInFrame(m23, 3) = 1 AND lagInFrame(m24, 2) = 1 AND lagInFrame(m25, 1) = 1 AND m26 = 1 AND step_ts < lagInFrame(step_ts, 25) + 59 + 1, toUInt8(1), toUInt8(0)) AS c26
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, row_number() OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pos
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, if(m1, 1, toUInt8(0)) AS step_idx
FROM (
SELECT person, step_ts, uuid, (event='A') AS m1, (event='A') AS m2, (event='A') AS m3, (event='A') AS m4, (event='A') AS m5, (event='A') AS m6, (event='A') AS m7, (event='A') AS m8, (event='A') AS m9, (event='A') AS m10, (event='A') AS m11, (event='A') AS m12, (event='A') AS m13, (event='A') AS m14, (event='A') AS m15, (event='A') AS m16, (event='A') AS m17, (event='A') AS m18, (event='A') AS m19, (event='A') AS m20, (event='A') AS m21, (event='A') AS m22, (event='A') AS m23, (event='A') AS m24, (event='A') AS m25, (event='A') AS m26
FROM e150k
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
CREATE TABLE s250k ENGINE=Memory AS
SELECT person, level, entry_ts, arrayResize(arrayMap(x -> tupleElement(x,2), chain), 26, toUInt64(0)) AS step_at
FROM (
SELECT person, level, end_pos, entry_ts,
arraySort(x -> tupleElement(x,1), groupArray(tuple(pos, step_ts))) AS chain
FROM (
SELECT *, tupleElement(winner,1) AS end_pos, tupleElement(winner,2) AS entry_ts FROM (
SELECT *, max(level_row) OVER (PARTITION BY person) AS level,
argMin(tuple(pos, entry_row), tuple(-toInt64(level_row), pos)) OVER (PARTITION BY person) AS winner
FROM (
SELECT *, if(level_row = 0, toUInt64(0), arrayElement([t0, t1, t2, t3, t4, t5, t6, t7, t8, t9, t10, t11, t12, t13, t14, t15, t16, t17, t18, t19, t20, t21, t22, t23, t24, t25], level_row)) AS entry_row
FROM (
SELECT *, if(c1 = 1, toUInt8(1), if(c2 = 1, toUInt8(2), if(c3 = 1, toUInt8(3), if(c4 = 1, toUInt8(4), if(c5 = 1, toUInt8(5), if(c6 = 1, toUInt8(6), if(c7 = 1, toUInt8(7), if(c8 = 1, toUInt8(8), if(c9 = 1, toUInt8(9), if(c10 = 1, toUInt8(10), if(c11 = 1, toUInt8(11), if(c12 = 1, toUInt8(12), if(c13 = 1, toUInt8(13), if(c14 = 1, toUInt8(14), if(c15 = 1, toUInt8(15), if(c16 = 1, toUInt8(16), if(c17 = 1, toUInt8(17), if(c18 = 1, toUInt8(18), if(c19 = 1, toUInt8(19), if(c20 = 1, toUInt8(20), if(c21 = 1, toUInt8(21), if(c22 = 1, toUInt8(22), if(c23 = 1, toUInt8(23), if(c24 = 1, toUInt8(24), if(c25 = 1, toUInt8(25), if(c26 = 1, toUInt8(26), toUInt8(0))))))))))))))))))))))))))) AS level_row
FROM (
SELECT *, 
lagInFrame(step_ts, 0) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t0,
lagInFrame(step_ts, 1) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t1,
lagInFrame(step_ts, 2) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t2,
lagInFrame(step_ts, 3) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t3,
lagInFrame(step_ts, 4) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t4,
lagInFrame(step_ts, 5) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t5,
lagInFrame(step_ts, 6) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t6,
lagInFrame(step_ts, 7) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t7,
lagInFrame(step_ts, 8) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t8,
lagInFrame(step_ts, 9) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t9,
lagInFrame(step_ts, 10) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t10,
lagInFrame(step_ts, 11) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t11,
lagInFrame(step_ts, 12) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t12,
lagInFrame(step_ts, 13) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t13,
lagInFrame(step_ts, 14) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t14,
lagInFrame(step_ts, 15) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t15,
lagInFrame(step_ts, 16) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t16,
lagInFrame(step_ts, 17) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t17,
lagInFrame(step_ts, 18) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t18,
lagInFrame(step_ts, 19) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t19,
lagInFrame(step_ts, 20) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t20,
lagInFrame(step_ts, 21) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t21,
lagInFrame(step_ts, 22) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t22,
lagInFrame(step_ts, 23) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t23,
lagInFrame(step_ts, 24) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t24,
lagInFrame(step_ts, 25) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t25,
if(m1, toUInt8(1), toUInt8(0)) AS c1,
if(lagInFrame(m1, 1) = 1 AND m2 = 1 AND step_ts < lagInFrame(step_ts, 1) + 59 + 1, toUInt8(1), toUInt8(0)) AS c2,
if(lagInFrame(m1, 2) = 1 AND lagInFrame(m2, 1) = 1 AND m3 = 1 AND step_ts < lagInFrame(step_ts, 2) + 59 + 1, toUInt8(1), toUInt8(0)) AS c3,
if(lagInFrame(m1, 3) = 1 AND lagInFrame(m2, 2) = 1 AND lagInFrame(m3, 1) = 1 AND m4 = 1 AND step_ts < lagInFrame(step_ts, 3) + 59 + 1, toUInt8(1), toUInt8(0)) AS c4,
if(lagInFrame(m1, 4) = 1 AND lagInFrame(m2, 3) = 1 AND lagInFrame(m3, 2) = 1 AND lagInFrame(m4, 1) = 1 AND m5 = 1 AND step_ts < lagInFrame(step_ts, 4) + 59 + 1, toUInt8(1), toUInt8(0)) AS c5,
if(lagInFrame(m1, 5) = 1 AND lagInFrame(m2, 4) = 1 AND lagInFrame(m3, 3) = 1 AND lagInFrame(m4, 2) = 1 AND lagInFrame(m5, 1) = 1 AND m6 = 1 AND step_ts < lagInFrame(step_ts, 5) + 59 + 1, toUInt8(1), toUInt8(0)) AS c6,
if(lagInFrame(m1, 6) = 1 AND lagInFrame(m2, 5) = 1 AND lagInFrame(m3, 4) = 1 AND lagInFrame(m4, 3) = 1 AND lagInFrame(m5, 2) = 1 AND lagInFrame(m6, 1) = 1 AND m7 = 1 AND step_ts < lagInFrame(step_ts, 6) + 59 + 1, toUInt8(1), toUInt8(0)) AS c7,
if(lagInFrame(m1, 7) = 1 AND lagInFrame(m2, 6) = 1 AND lagInFrame(m3, 5) = 1 AND lagInFrame(m4, 4) = 1 AND lagInFrame(m5, 3) = 1 AND lagInFrame(m6, 2) = 1 AND lagInFrame(m7, 1) = 1 AND m8 = 1 AND step_ts < lagInFrame(step_ts, 7) + 59 + 1, toUInt8(1), toUInt8(0)) AS c8,
if(lagInFrame(m1, 8) = 1 AND lagInFrame(m2, 7) = 1 AND lagInFrame(m3, 6) = 1 AND lagInFrame(m4, 5) = 1 AND lagInFrame(m5, 4) = 1 AND lagInFrame(m6, 3) = 1 AND lagInFrame(m7, 2) = 1 AND lagInFrame(m8, 1) = 1 AND m9 = 1 AND step_ts < lagInFrame(step_ts, 8) + 59 + 1, toUInt8(1), toUInt8(0)) AS c9,
if(lagInFrame(m1, 9) = 1 AND lagInFrame(m2, 8) = 1 AND lagInFrame(m3, 7) = 1 AND lagInFrame(m4, 6) = 1 AND lagInFrame(m5, 5) = 1 AND lagInFrame(m6, 4) = 1 AND lagInFrame(m7, 3) = 1 AND lagInFrame(m8, 2) = 1 AND lagInFrame(m9, 1) = 1 AND m10 = 1 AND step_ts < lagInFrame(step_ts, 9) + 59 + 1, toUInt8(1), toUInt8(0)) AS c10,
if(lagInFrame(m1, 10) = 1 AND lagInFrame(m2, 9) = 1 AND lagInFrame(m3, 8) = 1 AND lagInFrame(m4, 7) = 1 AND lagInFrame(m5, 6) = 1 AND lagInFrame(m6, 5) = 1 AND lagInFrame(m7, 4) = 1 AND lagInFrame(m8, 3) = 1 AND lagInFrame(m9, 2) = 1 AND lagInFrame(m10, 1) = 1 AND m11 = 1 AND step_ts < lagInFrame(step_ts, 10) + 59 + 1, toUInt8(1), toUInt8(0)) AS c11,
if(lagInFrame(m1, 11) = 1 AND lagInFrame(m2, 10) = 1 AND lagInFrame(m3, 9) = 1 AND lagInFrame(m4, 8) = 1 AND lagInFrame(m5, 7) = 1 AND lagInFrame(m6, 6) = 1 AND lagInFrame(m7, 5) = 1 AND lagInFrame(m8, 4) = 1 AND lagInFrame(m9, 3) = 1 AND lagInFrame(m10, 2) = 1 AND lagInFrame(m11, 1) = 1 AND m12 = 1 AND step_ts < lagInFrame(step_ts, 11) + 59 + 1, toUInt8(1), toUInt8(0)) AS c12,
if(lagInFrame(m1, 12) = 1 AND lagInFrame(m2, 11) = 1 AND lagInFrame(m3, 10) = 1 AND lagInFrame(m4, 9) = 1 AND lagInFrame(m5, 8) = 1 AND lagInFrame(m6, 7) = 1 AND lagInFrame(m7, 6) = 1 AND lagInFrame(m8, 5) = 1 AND lagInFrame(m9, 4) = 1 AND lagInFrame(m10, 3) = 1 AND lagInFrame(m11, 2) = 1 AND lagInFrame(m12, 1) = 1 AND m13 = 1 AND step_ts < lagInFrame(step_ts, 12) + 59 + 1, toUInt8(1), toUInt8(0)) AS c13,
if(lagInFrame(m1, 13) = 1 AND lagInFrame(m2, 12) = 1 AND lagInFrame(m3, 11) = 1 AND lagInFrame(m4, 10) = 1 AND lagInFrame(m5, 9) = 1 AND lagInFrame(m6, 8) = 1 AND lagInFrame(m7, 7) = 1 AND lagInFrame(m8, 6) = 1 AND lagInFrame(m9, 5) = 1 AND lagInFrame(m10, 4) = 1 AND lagInFrame(m11, 3) = 1 AND lagInFrame(m12, 2) = 1 AND lagInFrame(m13, 1) = 1 AND m14 = 1 AND step_ts < lagInFrame(step_ts, 13) + 59 + 1, toUInt8(1), toUInt8(0)) AS c14,
if(lagInFrame(m1, 14) = 1 AND lagInFrame(m2, 13) = 1 AND lagInFrame(m3, 12) = 1 AND lagInFrame(m4, 11) = 1 AND lagInFrame(m5, 10) = 1 AND lagInFrame(m6, 9) = 1 AND lagInFrame(m7, 8) = 1 AND lagInFrame(m8, 7) = 1 AND lagInFrame(m9, 6) = 1 AND lagInFrame(m10, 5) = 1 AND lagInFrame(m11, 4) = 1 AND lagInFrame(m12, 3) = 1 AND lagInFrame(m13, 2) = 1 AND lagInFrame(m14, 1) = 1 AND m15 = 1 AND step_ts < lagInFrame(step_ts, 14) + 59 + 1, toUInt8(1), toUInt8(0)) AS c15,
if(lagInFrame(m1, 15) = 1 AND lagInFrame(m2, 14) = 1 AND lagInFrame(m3, 13) = 1 AND lagInFrame(m4, 12) = 1 AND lagInFrame(m5, 11) = 1 AND lagInFrame(m6, 10) = 1 AND lagInFrame(m7, 9) = 1 AND lagInFrame(m8, 8) = 1 AND lagInFrame(m9, 7) = 1 AND lagInFrame(m10, 6) = 1 AND lagInFrame(m11, 5) = 1 AND lagInFrame(m12, 4) = 1 AND lagInFrame(m13, 3) = 1 AND lagInFrame(m14, 2) = 1 AND lagInFrame(m15, 1) = 1 AND m16 = 1 AND step_ts < lagInFrame(step_ts, 15) + 59 + 1, toUInt8(1), toUInt8(0)) AS c16,
if(lagInFrame(m1, 16) = 1 AND lagInFrame(m2, 15) = 1 AND lagInFrame(m3, 14) = 1 AND lagInFrame(m4, 13) = 1 AND lagInFrame(m5, 12) = 1 AND lagInFrame(m6, 11) = 1 AND lagInFrame(m7, 10) = 1 AND lagInFrame(m8, 9) = 1 AND lagInFrame(m9, 8) = 1 AND lagInFrame(m10, 7) = 1 AND lagInFrame(m11, 6) = 1 AND lagInFrame(m12, 5) = 1 AND lagInFrame(m13, 4) = 1 AND lagInFrame(m14, 3) = 1 AND lagInFrame(m15, 2) = 1 AND lagInFrame(m16, 1) = 1 AND m17 = 1 AND step_ts < lagInFrame(step_ts, 16) + 59 + 1, toUInt8(1), toUInt8(0)) AS c17,
if(lagInFrame(m1, 17) = 1 AND lagInFrame(m2, 16) = 1 AND lagInFrame(m3, 15) = 1 AND lagInFrame(m4, 14) = 1 AND lagInFrame(m5, 13) = 1 AND lagInFrame(m6, 12) = 1 AND lagInFrame(m7, 11) = 1 AND lagInFrame(m8, 10) = 1 AND lagInFrame(m9, 9) = 1 AND lagInFrame(m10, 8) = 1 AND lagInFrame(m11, 7) = 1 AND lagInFrame(m12, 6) = 1 AND lagInFrame(m13, 5) = 1 AND lagInFrame(m14, 4) = 1 AND lagInFrame(m15, 3) = 1 AND lagInFrame(m16, 2) = 1 AND lagInFrame(m17, 1) = 1 AND m18 = 1 AND step_ts < lagInFrame(step_ts, 17) + 59 + 1, toUInt8(1), toUInt8(0)) AS c18,
if(lagInFrame(m1, 18) = 1 AND lagInFrame(m2, 17) = 1 AND lagInFrame(m3, 16) = 1 AND lagInFrame(m4, 15) = 1 AND lagInFrame(m5, 14) = 1 AND lagInFrame(m6, 13) = 1 AND lagInFrame(m7, 12) = 1 AND lagInFrame(m8, 11) = 1 AND lagInFrame(m9, 10) = 1 AND lagInFrame(m10, 9) = 1 AND lagInFrame(m11, 8) = 1 AND lagInFrame(m12, 7) = 1 AND lagInFrame(m13, 6) = 1 AND lagInFrame(m14, 5) = 1 AND lagInFrame(m15, 4) = 1 AND lagInFrame(m16, 3) = 1 AND lagInFrame(m17, 2) = 1 AND lagInFrame(m18, 1) = 1 AND m19 = 1 AND step_ts < lagInFrame(step_ts, 18) + 59 + 1, toUInt8(1), toUInt8(0)) AS c19,
if(lagInFrame(m1, 19) = 1 AND lagInFrame(m2, 18) = 1 AND lagInFrame(m3, 17) = 1 AND lagInFrame(m4, 16) = 1 AND lagInFrame(m5, 15) = 1 AND lagInFrame(m6, 14) = 1 AND lagInFrame(m7, 13) = 1 AND lagInFrame(m8, 12) = 1 AND lagInFrame(m9, 11) = 1 AND lagInFrame(m10, 10) = 1 AND lagInFrame(m11, 9) = 1 AND lagInFrame(m12, 8) = 1 AND lagInFrame(m13, 7) = 1 AND lagInFrame(m14, 6) = 1 AND lagInFrame(m15, 5) = 1 AND lagInFrame(m16, 4) = 1 AND lagInFrame(m17, 3) = 1 AND lagInFrame(m18, 2) = 1 AND lagInFrame(m19, 1) = 1 AND m20 = 1 AND step_ts < lagInFrame(step_ts, 19) + 59 + 1, toUInt8(1), toUInt8(0)) AS c20,
if(lagInFrame(m1, 20) = 1 AND lagInFrame(m2, 19) = 1 AND lagInFrame(m3, 18) = 1 AND lagInFrame(m4, 17) = 1 AND lagInFrame(m5, 16) = 1 AND lagInFrame(m6, 15) = 1 AND lagInFrame(m7, 14) = 1 AND lagInFrame(m8, 13) = 1 AND lagInFrame(m9, 12) = 1 AND lagInFrame(m10, 11) = 1 AND lagInFrame(m11, 10) = 1 AND lagInFrame(m12, 9) = 1 AND lagInFrame(m13, 8) = 1 AND lagInFrame(m14, 7) = 1 AND lagInFrame(m15, 6) = 1 AND lagInFrame(m16, 5) = 1 AND lagInFrame(m17, 4) = 1 AND lagInFrame(m18, 3) = 1 AND lagInFrame(m19, 2) = 1 AND lagInFrame(m20, 1) = 1 AND m21 = 1 AND step_ts < lagInFrame(step_ts, 20) + 59 + 1, toUInt8(1), toUInt8(0)) AS c21,
if(lagInFrame(m1, 21) = 1 AND lagInFrame(m2, 20) = 1 AND lagInFrame(m3, 19) = 1 AND lagInFrame(m4, 18) = 1 AND lagInFrame(m5, 17) = 1 AND lagInFrame(m6, 16) = 1 AND lagInFrame(m7, 15) = 1 AND lagInFrame(m8, 14) = 1 AND lagInFrame(m9, 13) = 1 AND lagInFrame(m10, 12) = 1 AND lagInFrame(m11, 11) = 1 AND lagInFrame(m12, 10) = 1 AND lagInFrame(m13, 9) = 1 AND lagInFrame(m14, 8) = 1 AND lagInFrame(m15, 7) = 1 AND lagInFrame(m16, 6) = 1 AND lagInFrame(m17, 5) = 1 AND lagInFrame(m18, 4) = 1 AND lagInFrame(m19, 3) = 1 AND lagInFrame(m20, 2) = 1 AND lagInFrame(m21, 1) = 1 AND m22 = 1 AND step_ts < lagInFrame(step_ts, 21) + 59 + 1, toUInt8(1), toUInt8(0)) AS c22,
if(lagInFrame(m1, 22) = 1 AND lagInFrame(m2, 21) = 1 AND lagInFrame(m3, 20) = 1 AND lagInFrame(m4, 19) = 1 AND lagInFrame(m5, 18) = 1 AND lagInFrame(m6, 17) = 1 AND lagInFrame(m7, 16) = 1 AND lagInFrame(m8, 15) = 1 AND lagInFrame(m9, 14) = 1 AND lagInFrame(m10, 13) = 1 AND lagInFrame(m11, 12) = 1 AND lagInFrame(m12, 11) = 1 AND lagInFrame(m13, 10) = 1 AND lagInFrame(m14, 9) = 1 AND lagInFrame(m15, 8) = 1 AND lagInFrame(m16, 7) = 1 AND lagInFrame(m17, 6) = 1 AND lagInFrame(m18, 5) = 1 AND lagInFrame(m19, 4) = 1 AND lagInFrame(m20, 3) = 1 AND lagInFrame(m21, 2) = 1 AND lagInFrame(m22, 1) = 1 AND m23 = 1 AND step_ts < lagInFrame(step_ts, 22) + 59 + 1, toUInt8(1), toUInt8(0)) AS c23,
if(lagInFrame(m1, 23) = 1 AND lagInFrame(m2, 22) = 1 AND lagInFrame(m3, 21) = 1 AND lagInFrame(m4, 20) = 1 AND lagInFrame(m5, 19) = 1 AND lagInFrame(m6, 18) = 1 AND lagInFrame(m7, 17) = 1 AND lagInFrame(m8, 16) = 1 AND lagInFrame(m9, 15) = 1 AND lagInFrame(m10, 14) = 1 AND lagInFrame(m11, 13) = 1 AND lagInFrame(m12, 12) = 1 AND lagInFrame(m13, 11) = 1 AND lagInFrame(m14, 10) = 1 AND lagInFrame(m15, 9) = 1 AND lagInFrame(m16, 8) = 1 AND lagInFrame(m17, 7) = 1 AND lagInFrame(m18, 6) = 1 AND lagInFrame(m19, 5) = 1 AND lagInFrame(m20, 4) = 1 AND lagInFrame(m21, 3) = 1 AND lagInFrame(m22, 2) = 1 AND lagInFrame(m23, 1) = 1 AND m24 = 1 AND step_ts < lagInFrame(step_ts, 23) + 59 + 1, toUInt8(1), toUInt8(0)) AS c24,
if(lagInFrame(m1, 24) = 1 AND lagInFrame(m2, 23) = 1 AND lagInFrame(m3, 22) = 1 AND lagInFrame(m4, 21) = 1 AND lagInFrame(m5, 20) = 1 AND lagInFrame(m6, 19) = 1 AND lagInFrame(m7, 18) = 1 AND lagInFrame(m8, 17) = 1 AND lagInFrame(m9, 16) = 1 AND lagInFrame(m10, 15) = 1 AND lagInFrame(m11, 14) = 1 AND lagInFrame(m12, 13) = 1 AND lagInFrame(m13, 12) = 1 AND lagInFrame(m14, 11) = 1 AND lagInFrame(m15, 10) = 1 AND lagInFrame(m16, 9) = 1 AND lagInFrame(m17, 8) = 1 AND lagInFrame(m18, 7) = 1 AND lagInFrame(m19, 6) = 1 AND lagInFrame(m20, 5) = 1 AND lagInFrame(m21, 4) = 1 AND lagInFrame(m22, 3) = 1 AND lagInFrame(m23, 2) = 1 AND lagInFrame(m24, 1) = 1 AND m25 = 1 AND step_ts < lagInFrame(step_ts, 24) + 59 + 1, toUInt8(1), toUInt8(0)) AS c25,
if(lagInFrame(m1, 25) = 1 AND lagInFrame(m2, 24) = 1 AND lagInFrame(m3, 23) = 1 AND lagInFrame(m4, 22) = 1 AND lagInFrame(m5, 21) = 1 AND lagInFrame(m6, 20) = 1 AND lagInFrame(m7, 19) = 1 AND lagInFrame(m8, 18) = 1 AND lagInFrame(m9, 17) = 1 AND lagInFrame(m10, 16) = 1 AND lagInFrame(m11, 15) = 1 AND lagInFrame(m12, 14) = 1 AND lagInFrame(m13, 13) = 1 AND lagInFrame(m14, 12) = 1 AND lagInFrame(m15, 11) = 1 AND lagInFrame(m16, 10) = 1 AND lagInFrame(m17, 9) = 1 AND lagInFrame(m18, 8) = 1 AND lagInFrame(m19, 7) = 1 AND lagInFrame(m20, 6) = 1 AND lagInFrame(m21, 5) = 1 AND lagInFrame(m22, 4) = 1 AND lagInFrame(m23, 3) = 1 AND lagInFrame(m24, 2) = 1 AND lagInFrame(m25, 1) = 1 AND m26 = 1 AND step_ts < lagInFrame(step_ts, 25) + 59 + 1, toUInt8(1), toUInt8(0)) AS c26
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, step_idx, row_number() OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pos
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15, m16, m17, m18, m19, m20, m21, m22, m23, m24, m25, m26, if(m1, 1, toUInt8(0)) AS step_idx
FROM (
SELECT person, step_ts, uuid, (event='A') AS m1, (event='A') AS m2, (event='A') AS m3, (event='A') AS m4, (event='A') AS m5, (event='A') AS m6, (event='A') AS m7, (event='A') AS m8, (event='A') AS m9, (event='A') AS m10, (event='A') AS m11, (event='A') AS m12, (event='A') AS m13, (event='A') AS m14, (event='A') AS m15, (event='A') AS m16, (event='A') AS m17, (event='A') AS m18, (event='A') AS m19, (event='A') AS m20, (event='A') AS m21, (event='A') AS m22, (event='A') AS m23, (event='A') AS m24, (event='A') AS m25, (event='A') AS m26
FROM e250k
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
SELECT 'S15' , level, entry_ts, step_at[26] FROM s15k;
SELECT 'S150', level, entry_ts, step_at[26] FROM s150k;
SELECT 'S250', level, entry_ts, step_at[26] FROM s250k;

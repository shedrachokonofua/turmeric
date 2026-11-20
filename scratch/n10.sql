CREATE TABLE e (person String, step_ts UInt64, uuid String, event String) ENGINE=Memory;
INSERT INTO e SELECT 'many', toUInt64(number), toString(number), 'A' FROM numbers(100);
CREATE TABLE s ENGINE=Memory AS
SELECT *, if(level_row = 0, toUInt64(0), arrayElement([t0, t1, t2, t3, t4, t5, t6, t7, t8, t9], level_row)) AS entry_row
FROM (
SELECT *, if(c1 = 1, toUInt8(1), if(c2 = 1, toUInt8(2), if(c3 = 1, toUInt8(3), if(c4 = 1, toUInt8(4), if(c5 = 1, toUInt8(5), if(c6 = 1, toUInt8(6), if(c7 = 1, toUInt8(7), if(c8 = 1, toUInt8(8), if(c9 = 1, toUInt8(9), if(c10 = 1, toUInt8(10), toUInt8(0))))))))))) AS level_row FROM (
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
if(m1, toUInt8(1), toUInt8(0)) AS c1,
if(lagInFrame(m1, 1) = 1 AND m2 = 1 AND step_ts < lagInFrame(step_ts, 1) + 59 + 1, toUInt8(1), toUInt8(0)) AS c2,
if(lagInFrame(m1, 2) = 1 AND lagInFrame(m2, 1) = 1 AND m3 = 1 AND step_ts < lagInFrame(step_ts, 2) + 59 + 1, toUInt8(1), toUInt8(0)) AS c3,
if(lagInFrame(m1, 3) = 1 AND lagInFrame(m2, 2) = 1 AND lagInFrame(m3, 1) = 1 AND m4 = 1 AND step_ts < lagInFrame(step_ts, 3) + 59 + 1, toUInt8(1), toUInt8(0)) AS c4,
if(lagInFrame(m1, 4) = 1 AND lagInFrame(m2, 3) = 1 AND lagInFrame(m3, 2) = 1 AND lagInFrame(m4, 1) = 1 AND m5 = 1 AND step_ts < lagInFrame(step_ts, 4) + 59 + 1, toUInt8(1), toUInt8(0)) AS c5,
if(lagInFrame(m1, 5) = 1 AND lagInFrame(m2, 4) = 1 AND lagInFrame(m3, 3) = 1 AND lagInFrame(m4, 2) = 1 AND lagInFrame(m5, 1) = 1 AND m6 = 1 AND step_ts < lagInFrame(step_ts, 5) + 59 + 1, toUInt8(1), toUInt8(0)) AS c6,
if(lagInFrame(m1, 6) = 1 AND lagInFrame(m2, 5) = 1 AND lagInFrame(m3, 4) = 1 AND lagInFrame(m4, 3) = 1 AND lagInFrame(m5, 2) = 1 AND lagInFrame(m6, 1) = 1 AND m7 = 1 AND step_ts < lagInFrame(step_ts, 6) + 59 + 1, toUInt8(1), toUInt8(0)) AS c7,
if(lagInFrame(m1, 7) = 1 AND lagInFrame(m2, 6) = 1 AND lagInFrame(m3, 5) = 1 AND lagInFrame(m4, 4) = 1 AND lagInFrame(m5, 3) = 1 AND lagInFrame(m6, 2) = 1 AND lagInFrame(m7, 1) = 1 AND m8 = 1 AND step_ts < lagInFrame(step_ts, 7) + 59 + 1, toUInt8(1), toUInt8(0)) AS c8,
if(lagInFrame(m1, 8) = 1 AND lagInFrame(m2, 7) = 1 AND lagInFrame(m3, 6) = 1 AND lagInFrame(m4, 5) = 1 AND lagInFrame(m5, 4) = 1 AND lagInFrame(m6, 3) = 1 AND lagInFrame(m7, 2) = 1 AND lagInFrame(m8, 1) = 1 AND m9 = 1 AND step_ts < lagInFrame(step_ts, 8) + 59 + 1, toUInt8(1), toUInt8(0)) AS c9,
if(lagInFrame(m1, 9) = 1 AND lagInFrame(m2, 8) = 1 AND lagInFrame(m3, 7) = 1 AND lagInFrame(m4, 6) = 1 AND lagInFrame(m5, 5) = 1 AND lagInFrame(m6, 4) = 1 AND lagInFrame(m7, 3) = 1 AND lagInFrame(m8, 2) = 1 AND lagInFrame(m9, 1) = 1 AND m10 = 1 AND step_ts < lagInFrame(step_ts, 9) + 59 + 1, toUInt8(1), toUInt8(0)) AS c10
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, step_idx, row_number() OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pos FROM (
SELECT person, step_ts, uuid, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, if(m1, 1, toUInt8(0)) AS step_idx FROM (
SELECT person, step_ts, uuid, (event='A') AS m1, (event='A') AS m2, (event='A') AS m3, (event='A') AS m4, (event='A') AS m5, (event='A') AS m6, (event='A') AS m7, (event='A') AS m8, (event='A') AS m9, (event='A') AS m10 FROM e
)
)
)
)
);
SELECT count() FROM s;

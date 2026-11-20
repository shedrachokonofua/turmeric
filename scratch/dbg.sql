CREATE TABLE e (person String, step_ts UInt64, uuid String, event String) ENGINE=Memory;
INSERT INTO e SELECT 'many', toUInt64(number), toString(number), 'A' FROM numbers(10);
CREATE TABLE s ENGINE=Memory AS SELECT *, if(c1 = 1, toUInt8(1), if(c2 = 1, toUInt8(2), if(c3 = 1, toUInt8(3), toUInt8(0)))) AS level_row, if(level_row = 0, toUInt64(0), arrayElement([t0, t1, t2], level_row)) AS entry_row
FROM (
SELECT *, 
lagInFrame(step_ts, 0) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t0,
lagInFrame(step_ts, 1) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t1,
lagInFrame(step_ts, 2) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS t2,
if(m1, toUInt8(1), toUInt8(0)) AS c1,
if(lagInFrame(m1, 1) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) = 1 AND m2 = 1 AND step_ts < lagInFrame(step_ts, 1) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) + 59 + 1, toUInt8(1), toUInt8(0)) AS c2,
if(lagInFrame(m1, 2) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) = 1 AND lagInFrame(m2, 1) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) = 1 AND m3 = 1 AND step_ts < lagInFrame(step_ts, 2) OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) + 59 + 1, toUInt8(1), toUInt8(0)) AS c3
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, step_idx, row_number() OVER (PARTITION BY person ORDER BY step_ts, step_idx, uuid) AS pos
FROM (
SELECT person, step_ts, uuid, m1, m2, m3, if(m1, toUInt8(1), if(m2, toUInt8(2), if(m3, toUInt8(3), toUInt8(0)))) AS step_idx
FROM (
SELECT person, step_ts, uuid, (event='A') AS m1, (event='A') AS m2, (event='A') AS m3
FROM e
)
)
)
);
SELECT step_ts, m1, m2, m3, t0, t1, t2, c1, c2, c3, level_row, entry_row FROM s ORDER BY step_ts;

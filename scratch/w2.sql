CREATE TABLE t (person String, step_ts UInt64) ENGINE=Memory;
INSERT INTO t SELECT 'a', toUInt64(number) FROM numbers(3);
SELECT *, lagInFrame(step_ts, 1) OVER (PARTITION BY person ORDER BY step_ts) AS t1, lagInFrame(step_ts, 2) OVER (PARTITION BY person ORDER BY step_ts) AS t2 FROM t;

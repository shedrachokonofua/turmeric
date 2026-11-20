CREATE TABLE events (person String, step_ts UInt64, uuid String, event String) ENGINE=Memory;
INSERT INTO events SELECT * FROM (SELECT 'p1' AS person, toUInt64(0) AS step_ts, 'u0' AS uuid, 'A' AS event UNION ALL SELECT 'p1', 1, 'u1', 'B');
SELECT count() FROM events;

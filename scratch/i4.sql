CREATE TABLE events (person String, step_ts UInt64, uuid String, event String) ENGINE=Memory;
INSERT INTO events SELECT 'p1', 0, 'u0', 'A';
SELECT count() FROM events;

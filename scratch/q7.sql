DROP DICTIONARY IF EXISTS t1.d_pass;
CREATE DICTIONARY t1.d_pass (person_id String, allowed UInt8) PRIMARY KEY person_id SOURCE(CLICKHOUSE(QUERY 'SELECT person_id, toUInt8(plan != ''free'') AS allowed FROM (SELECT ''alice'' AS person_id, ''pro'' AS plan UNION ALL SELECT ''bob'', ''free'')')) LIFETIME(MIN 1 MAX 5) LAYOUT(HASHED());
DROP DICTIONARY IF EXISTS t1.d_ident2;
CREATE DICTIONARY t1.d_ident2 (distinct_id String, person_id String) PRIMARY KEY distinct_id SOURCE(CLICKHOUSE(QUERY 'SELECT distinct_id, person_id FROM (SELECT ''d1'' AS distinct_id, ''alice'' AS person_id UNION ALL SELECT ''d2'', ''bob'')')) LIFETIME(MIN 1 MAX 5) LAYOUT(HASHED());
DROP ROW POLICY IF EXISTS pol_u2 ON t1.ev;
CREATE ROW POLICY pol_u2 ON t1.ev FOR SELECT USING project_id = 'p1' AND JSONExtractString(properties, 'env') = 'prod' AND dictGetOrDefault('t1.d_pass', 'allowed', tuple(dictGetOrDefault('t1.d_ident2', 'person_id', tuple(person_key), '')), 0) = 1 TO u2;
ALTER TABLE t1.ev ADD COLUMN IF NOT EXISTS person_key String DEFAULT '';
ALTER TABLE t1.ev UPDATE person_key = 'd1' WHERE ts = toDateTime64('2026-01-01 00:00:00', 3, 'UTC');
ALTER TABLE t1.ev UPDATE person_key = 'd2' WHERE ts = toDateTime64('2026-01-02 00:00:00', 3, 'UTC');

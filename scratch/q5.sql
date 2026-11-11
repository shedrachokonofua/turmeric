DROP TABLE IF EXISTS t1.mv;
CREATE TABLE t1.mv (k String, properties String) ENGINE=MergeTree ORDER BY k;
INSERT INTO t1.mv VALUES ('a', '{"keep": 1, "hide": "X"}'), ('b', '{}');
ALTER TABLE t1.mv ADD COLUMN IF NOT EXISTS sanitized String MATERIALIZED concat('{', arrayStringConcat(arrayMap(t -> concat(toJSONString(t.1), ':', t.2), arrayFilter(t -> NOT has(['hide'], t.1), JSONExtractKeysAndValuesRaw(properties))), ','), '}');
SELECT k, sanitized FROM t1.mv ORDER BY k;

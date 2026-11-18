-- Materialized copies of the frequently read captured event properties.
-- ClickHouse evaluates a DEFAULT column from `properties` when an INSERT
-- omits it, so writers keep inserting only the JSON object and never name
-- these columns. A missing or non-string JSON value stores ''.
--
-- The columns are DEFAULT rather than MATERIALIZED. ClickHouse 26.6 moves a
-- predicate on a MATERIALIZED column into PREWHERE and then evaluates the
-- column as its default, dropping rows that the same predicate matches in
-- WHERE; the provisioned reader is readonly and cannot disable that move per
-- query. A DEFAULT column stores the value on insert and can be projected by
-- `SELECT *`, so predicates stay correct without a query setting.
--
-- Existing rows are query-correct as soon as this migration finishes:
-- ADD COLUMN gives old parts the default expression, and MATERIALIZE COLUMN
-- rewrites them so the stored value, not a read-time default, is what
-- PREWHERE sees. The pass waits (mutations_sync = 2), is not destructive, and
-- does not drop or rename anything. No rewrite is required on a fresh table.
ALTER TABLE turmeric.events ADD COLUMN IF NOT EXISTS prop_current_url String DEFAULT if(JSONType(properties, '$current_url') = 'String', JSONExtractString(properties, '$current_url'), '') CODEC(ZSTD);
ALTER TABLE turmeric.events ADD COLUMN IF NOT EXISTS prop_pathname String DEFAULT if(JSONType(properties, '$pathname') = 'String', JSONExtractString(properties, '$pathname'), '') CODEC(ZSTD);
ALTER TABLE turmeric.events ADD COLUMN IF NOT EXISTS prop_host String DEFAULT if(JSONType(properties, '$host') = 'String', JSONExtractString(properties, '$host'), '') CODEC(ZSTD);
ALTER TABLE turmeric.events ADD COLUMN IF NOT EXISTS prop_event_type String DEFAULT if(JSONType(properties, '$event_type') = 'String', JSONExtractString(properties, '$event_type'), '') CODEC(ZSTD);
ALTER TABLE turmeric.events MATERIALIZE COLUMN prop_current_url SETTINGS mutations_sync = 2;
ALTER TABLE turmeric.events MATERIALIZE COLUMN prop_pathname SETTINGS mutations_sync = 2;
ALTER TABLE turmeric.events MATERIALIZE COLUMN prop_host SETTINGS mutations_sync = 2;
ALTER TABLE turmeric.events MATERIALIZE COLUMN prop_event_type SETTINGS mutations_sync = 2;

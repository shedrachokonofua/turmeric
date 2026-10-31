-- Query expansion reads the lookup table's declared source and value type from the
-- mirror; before this column only the tombstone and rows were mirrored. Mirror
-- workers replay retained Postgres state on start, refilling existing rows.
ALTER TABLE turmeric.lookup_tables ADD COLUMN IF NOT EXISTS definition String;

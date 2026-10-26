CREATE TABLE IF NOT EXISTS turmeric.virtual_events (
    project_id String, name String, definition String, version UInt64,
    updated_at DateTime64(6, 'UTC'), deleted UInt8 DEFAULT 0
) ENGINE = ReplacingMergeTree(version) ORDER BY (project_id, name);

CREATE TABLE IF NOT EXISTS turmeric.property_rules (
    project_id String, name String, definition String, version UInt64,
    updated_at DateTime64(6, 'UTC'), deleted UInt8 DEFAULT 0
) ENGINE = ReplacingMergeTree(version) ORDER BY (project_id, name);

CREATE TABLE IF NOT EXISTS turmeric.lookup_tables (
    project_id String, name String, version UInt64,
    updated_at DateTime64(6, 'UTC'), deleted UInt8 DEFAULT 0
) ENGINE = ReplacingMergeTree(version) ORDER BY (project_id, name);

CREATE TABLE IF NOT EXISTS turmeric.lookup_rows (
    project_id String, name String, key String, value String,
    version UInt64, deleted UInt8 DEFAULT 0
) ENGINE = ReplacingMergeTree(version) ORDER BY (project_id, name, key);

CREATE TABLE IF NOT EXISTS turmeric.endpoint_patterns (
    project_id String, pattern String, version UInt64,
    updated_at DateTime64(6, 'UTC'), deleted UInt8 DEFAULT 0
) ENGINE = ReplacingMergeTree(version) ORDER BY (project_id, pattern);

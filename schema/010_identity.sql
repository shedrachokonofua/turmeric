CREATE TABLE IF NOT EXISTS turmeric.person_distinct_id
(
    project_id String,
    distinct_id String,
    person_id String,
    version UInt64,
    expire_at DateTime
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (project_id, distinct_id)
TTL expire_at DELETE;

CREATE DICTIONARY IF NOT EXISTS turmeric.person_identity
(
    project_id String,
    distinct_id String,
    person_id String
)
PRIMARY KEY project_id, distinct_id
SOURCE(CLICKHOUSE(QUERY 'SELECT project_id, distinct_id, person_id FROM turmeric.person_distinct_id FINAL WHERE expire_at > now()'))
LIFETIME(MIN 1 MAX 5)
LAYOUT(COMPLEX_KEY_HASHED());

CREATE TABLE IF NOT EXISTS turmeric.ingestion_warnings
(
    project_id LowCardinality(String),
    ts DateTime64(3, 'UTC'),
    channel LowCardinality(String),
    reason LowCardinality(String),
    batch_id UUID,
    expire_at DateTime('UTC')
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (project_id, ts, batch_id, channel, reason)
TTL expire_at DELETE
SETTINGS non_replicated_deduplication_window = 1000;

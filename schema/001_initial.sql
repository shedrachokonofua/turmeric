CREATE DATABASE IF NOT EXISTS turmeric;

CREATE TABLE IF NOT EXISTS turmeric.events
(
    project_id LowCardinality(String),
    uuid UUID,
    event LowCardinality(String),
    distinct_id String,
    session_id String,
    ts DateTime64(3, 'UTC'),
    client_ts DateTime64(3, 'UTC'),
    sent_at DateTime64(3, 'UTC'),
    received_at DateTime64(3, 'UTC'),
    properties String CODEC(ZSTD),
    groups Map(LowCardinality(String), String),
    person_properties String DEFAULT '{}',
    release LowCardinality(String),
    trace_id String,
    span_id String,
    batch_id String,
    expire_at DateTime
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (project_id, toDate(ts), distinct_id, ts)
TTL expire_at
SETTINGS non_replicated_deduplication_window = 1000;

CREATE TABLE IF NOT EXISTS turmeric.sessions
(
    project_id LowCardinality(String),
    session_id String,
    distinct_id AggregateFunction(argMax, String, DateTime64(3, 'UTC')),
    `start` AggregateFunction(min, DateTime64(3, 'UTC')),
    `end` AggregateFunction(max, DateTime64(3, 'UTC')),
    event_count AggregateFunction(count),
    pageview_count AggregateFunction(sum, UInt64),
    autocapture_count AggregateFunction(sum, UInt64),
    entry_url AggregateFunction(argMin, String, DateTime64(3, 'UTC')),
    exit_url AggregateFunction(argMax, String, DateTime64(3, 'UTC')),
    expire_at SimpleAggregateFunction(max, DateTime)
)
ENGINE = AggregatingMergeTree
ORDER BY (project_id, session_id)
TTL expire_at
SETTINGS non_replicated_deduplication_window = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS turmeric.sessions_mv TO turmeric.sessions AS
SELECT
    project_id,
    session_id,
    argMaxState(distinct_id, ts) AS distinct_id,
    minState(ts) AS `start`,
    maxState(ts) AS `end`,
    countState() AS event_count,
    sumState(toUInt64(event = 'page_view')) AS pageview_count,
    sumState(toUInt64(event IN ('click', 'change', 'submit', 'copy', 'cut', 'paste'))) AS autocapture_count,
    argMinState(JSONExtractString(properties, '$current_url'), ts) AS entry_url,
    argMaxState(JSONExtractString(properties, '$current_url'), ts) AS exit_url,
    max(expire_at) AS expire_at
FROM turmeric.events
GROUP BY project_id, session_id;

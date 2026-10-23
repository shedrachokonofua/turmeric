CREATE TABLE IF NOT EXISTS turmeric.network
(
    project_id LowCardinality(String), uuid UUID, session_id String, distinct_id String,
    ts DateTime64(3, 'UTC'), client_ts DateTime64(3, 'UTC'), received_at DateTime64(3, 'UTC'),
    endpoint_pattern_id String DEFAULT '', method LowCardinality(String), url String CODEC(ZSTD),
    host LowCardinality(String), path String CODEC(ZSTD), status Nullable(UInt16),
    initiator LowCardinality(String), start Float64, duration Float64, timing String CODEC(ZSTD),
    request_headers Map(String, String), response_headers Map(String, String),
    request_body String CODEC(ZSTD), response_body String CODEC(ZSTD),
    trace_id String, span_id String, error String CODEC(ZSTD), expire_at DateTime
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (project_id, toDate(ts), session_id, ts)
TTL expire_at
SETTINGS non_replicated_deduplication_window = 1000;

CREATE TABLE IF NOT EXISTS turmeric.errors
(
    project_id LowCardinality(String), uuid UUID, session_id String, distinct_id String,
    ts DateTime64(3, 'UTC'), client_ts DateTime64(3, 'UTC'), received_at DateTime64(3, 'UTC'),
    kind LowCardinality(String), level LowCardinality(String), type String, message String CODEC(ZSTD),
    raw_stack String CODEC(ZSTD), symbolicated_stack String DEFAULT '' CODEC(ZSTD),
    fingerprint String, args String CODEC(ZSTD), release LowCardinality(String),
    url String CODEC(ZSTD), trace_id String DEFAULT '', expire_at DateTime
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (project_id, toDate(ts), fingerprint, ts)
TTL expire_at
SETTINGS non_replicated_deduplication_window = 1000;

CREATE TABLE IF NOT EXISTS turmeric.vitals
(
    project_id LowCardinality(String), uuid UUID, session_id String, distinct_id String,
    ts DateTime64(3, 'UTC'), client_ts DateTime64(3, 'UTC'), received_at DateTime64(3, 'UTC'),
    name LowCardinality(String), value Float64, rating LowCardinality(String),
    navigation_type LowCardinality(String), attribution String CODEC(ZSTD), loaf_scripts String CODEC(ZSTD),
    profile_ref String CODEC(ZSTD), url String DEFAULT '', release LowCardinality(String) DEFAULT '',
    expire_at DateTime
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (project_id, toDate(ts), name, ts)
TTL expire_at
SETTINGS non_replicated_deduplication_window = 1000;

CREATE TABLE IF NOT EXISTS turmeric.replay_index
(
    project_id LowCardinality(String), session_id String, seq UInt64, object_key String CODEC(ZSTD),
    first_ts DateTime64(3, 'UTC'), last_ts DateTime64(3, 'UTC'), bytes UInt64, raw_bytes UInt64,
    asset_refs Array(String), key_ref String, received_at DateTime64(3, 'UTC'), expire_at DateTime
)
ENGINE = MergeTree
ORDER BY (project_id, session_id, seq)
TTL expire_at
SETTINGS non_replicated_deduplication_window = 1000;

ALTER TABLE turmeric.sessions
    ADD COLUMN IF NOT EXISTS error_count AggregateFunction(sum, UInt64),
    ADD COLUMN IF NOT EXISTS console_error_count AggregateFunction(sum, UInt64),
    ADD COLUMN IF NOT EXISTS network_count AggregateFunction(sum, UInt64),
    ADD COLUMN IF NOT EXISTS network_error_count AggregateFunction(sum, UInt64),
    ADD COLUMN IF NOT EXISTS worst_lcp AggregateFunction(max, Float64),
    ADD COLUMN IF NOT EXISTS worst_inp AggregateFunction(max, Float64),
    ADD COLUMN IF NOT EXISTS worst_cls AggregateFunction(max, Float64),
    ADD COLUMN IF NOT EXISTS replay_chunks AggregateFunction(sum, UInt64),
    ADD COLUMN IF NOT EXISTS replay_bytes AggregateFunction(sum, UInt64),
    ADD COLUMN IF NOT EXISTS last_replay_ts AggregateFunction(max, DateTime64(3, 'UTC'));

CREATE MATERIALIZED VIEW IF NOT EXISTS turmeric.sessions_network_mv TO turmeric.sessions AS
SELECT project_id, session_id, argMaxState(distinct_id, ts) AS distinct_id,
    minState(ts) AS `start`, maxState(ts) AS `end`,
    sumState(toUInt64(1)) AS network_count,
    sumState(toUInt64(ifNull(status >= 400, false) OR error != '')) AS network_error_count,
    max(expire_at) AS expire_at
FROM turmeric.network GROUP BY project_id, session_id;

CREATE MATERIALIZED VIEW IF NOT EXISTS turmeric.sessions_errors_mv TO turmeric.sessions AS
SELECT project_id, session_id, argMaxState(distinct_id, ts) AS distinct_id,
    minState(ts) AS `start`, maxState(ts) AS `end`,
    sumState(toUInt64(kind != 'console')) AS error_count,
    sumState(toUInt64(kind = 'console' AND level = 'error')) AS console_error_count,
    max(expire_at) AS expire_at
FROM turmeric.errors GROUP BY project_id, session_id;

CREATE MATERIALIZED VIEW IF NOT EXISTS turmeric.sessions_vitals_mv TO turmeric.sessions AS
SELECT project_id, session_id, argMaxState(distinct_id, ts) AS distinct_id,
    minState(ts) AS `start`, maxState(ts) AS `end`,
    maxState(if(name = 'lcp', value, toFloat64(0))) AS worst_lcp,
    maxState(if(name = 'inp', value, toFloat64(0))) AS worst_inp,
    maxState(if(name = 'cls', value, toFloat64(0))) AS worst_cls,
    max(expire_at) AS expire_at
FROM turmeric.vitals GROUP BY project_id, session_id;

CREATE MATERIALIZED VIEW IF NOT EXISTS turmeric.sessions_replay_mv TO turmeric.sessions AS
SELECT project_id, session_id, minState(first_ts) AS `start`, maxState(last_ts) AS `end`,
    sumState(toUInt64(1)) AS replay_chunks, sumState(bytes) AS replay_bytes,
    maxState(last_ts) AS last_replay_ts, max(expire_at) AS expire_at
FROM turmeric.replay_index GROUP BY project_id, session_id;

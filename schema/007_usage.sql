ALTER TABLE turmeric.replay_index ADD COLUMN IF NOT EXISTS bytes_stored UInt64 DEFAULT bytes;

CREATE TABLE IF NOT EXISTS turmeric.usage_daily
(
    project_id LowCardinality(String),
    day Date,
    events UInt64,
    network_records UInt64,
    network_body_bytes UInt64,
    errors UInt64,
    console_records UInt64,
    vitals UInt64,
    replay_bytes_stored UInt64,
    sessions UInt64
)
ENGINE = SummingMergeTree
PARTITION BY toYYYYMM(day)
ORDER BY (project_id, day)
SETTINGS non_replicated_deduplication_window = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS turmeric.usage_events_mv TO turmeric.usage_daily AS
SELECT project_id, toDate(ts, 'UTC') AS day, count() AS events
FROM turmeric.events GROUP BY project_id, day;

CREATE MATERIALIZED VIEW IF NOT EXISTS turmeric.usage_network_mv TO turmeric.usage_daily AS
SELECT project_id, toDate(ts, 'UTC') AS day, count() AS network_records,
    sum(length(JSONExtractString(request_body, 'body')) + length(JSONExtractString(response_body, 'body'))) AS network_body_bytes
FROM turmeric.network GROUP BY project_id, day;

CREATE MATERIALIZED VIEW IF NOT EXISTS turmeric.usage_errors_mv TO turmeric.usage_daily AS
SELECT project_id, toDate(ts, 'UTC') AS day,
    sumIf(count, kind != 'console') AS errors,
    sumIf(count, kind = 'console') AS console_records
FROM turmeric.errors GROUP BY project_id, day;

CREATE MATERIALIZED VIEW IF NOT EXISTS turmeric.usage_vitals_mv TO turmeric.usage_daily AS
SELECT project_id, toDate(ts, 'UTC') AS day, count() AS vitals
FROM turmeric.vitals GROUP BY project_id, day;

CREATE MATERIALIZED VIEW IF NOT EXISTS turmeric.usage_replay_mv TO turmeric.usage_daily AS
SELECT project_id, toDate(first_ts, 'UTC') AS day, sum(bytes_stored) AS replay_bytes_stored
FROM turmeric.replay_index GROUP BY project_id, day;

-- Session starts can move to an earlier day when an older batch arrives.
-- Merge states before assigning a day; counting MV input blocks is not exact.
CREATE VIEW IF NOT EXISTS turmeric.usage_session_daily AS
SELECT project_id, toDate(started_at, 'UTC') AS day, count() AS sessions
FROM
(
    SELECT project_id, session_id, minMerge(start) AS started_at
    FROM turmeric.sessions GROUP BY project_id, session_id
)
GROUP BY project_id, day;

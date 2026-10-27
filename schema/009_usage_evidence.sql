-- Identity and counters share one row and one snapshot; source TTL cannot erase evidence.
ALTER TABLE turmeric.usage_daily ADD COLUMN IF NOT EXISTS contribution String DEFAULT '';
ALTER TABLE turmeric.usage_daily MODIFY ORDER BY (project_id, day, contribution);

DROP VIEW IF EXISTS turmeric.usage_events_mv;
DROP VIEW IF EXISTS turmeric.usage_network_mv;
DROP VIEW IF EXISTS turmeric.usage_errors_mv;
DROP VIEW IF EXISTS turmeric.usage_vitals_mv;
DROP VIEW IF EXISTS turmeric.usage_replay_mv;

CREATE MATERIALIZED VIEW IF NOT EXISTS turmeric.usage_events_mv TO turmeric.usage_daily AS
SELECT project_id, toDate(ts, 'UTC') AS day, concat('events:', toString(uuid)) AS contribution, count() AS events
FROM turmeric.events GROUP BY project_id, day, contribution;

CREATE MATERIALIZED VIEW IF NOT EXISTS turmeric.usage_network_mv TO turmeric.usage_daily AS
SELECT project_id, toDate(ts, 'UTC') AS day, concat('network:', toString(uuid)) AS contribution, count() AS network_records,
    sum(length(JSONExtractString(request_body, 'body')) + length(JSONExtractString(response_body, 'body'))) AS network_body_bytes
FROM turmeric.network GROUP BY project_id, day, contribution;

CREATE MATERIALIZED VIEW IF NOT EXISTS turmeric.usage_errors_mv TO turmeric.usage_daily AS
SELECT project_id, toDate(ts, 'UTC') AS day, concat('errors:', toString(uuid)) AS contribution,
    sumIf(count, kind != 'console') AS errors, sumIf(count, kind = 'console') AS console_records
FROM turmeric.errors GROUP BY project_id, day, contribution;

CREATE MATERIALIZED VIEW IF NOT EXISTS turmeric.usage_vitals_mv TO turmeric.usage_daily AS
SELECT project_id, toDate(ts, 'UTC') AS day, concat('vitals:', toString(uuid)) AS contribution, count() AS vitals
FROM turmeric.vitals GROUP BY project_id, day, contribution;

CREATE MATERIALIZED VIEW IF NOT EXISTS turmeric.usage_replay_mv TO turmeric.usage_daily AS
SELECT project_id, toDate(first_ts, 'UTC') AS day, concat('replay:', object_key) AS contribution, sum(bytes_stored) AS replay_bytes_stored
FROM turmeric.replay_index GROUP BY project_id, day, contribution;

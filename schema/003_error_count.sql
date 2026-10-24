-- Coalesced SDK error records: one row can stand for several occurrences.
-- Sessions aggregated before this migration keep their per-row counts; the
-- view below counts coalesced occurrences from here on.
ALTER TABLE turmeric.errors
ADD COLUMN IF NOT EXISTS count UInt32 DEFAULT 1;

DROP VIEW IF EXISTS turmeric.sessions_errors_mv;

CREATE MATERIALIZED VIEW IF NOT EXISTS turmeric.sessions_errors_mv TO turmeric.sessions AS
SELECT project_id, session_id, argMaxState(distinct_id, ts) AS distinct_id,
    minState(ts) AS `start`, maxState(ts) AS `end`,
    sumState(if(kind != 'console', toUInt64(count), toUInt64(0))) AS error_count,
    sumState(if(kind = 'console' AND level = 'error', toUInt64(count), toUInt64(0))) AS console_error_count,
    max(expire_at) AS expire_at
FROM turmeric.errors GROUP BY project_id, session_id;

-- 001 counted a name that no producer emits; the SDK and the wire contract
-- use `$pageview` (sdk/browser/src/navigation.ts), so every session stored
-- pageview_count = 0. Recreate the view with the producer's name. The
-- original migration stays untouched because applied versions are checksummed.
--
-- Sessions aggregated before this migration keep the zero they already
-- stored; events received after it add to those rows. Recomputing every old
-- row from `events` here would double-count blocks inserted while the
-- migration runs, so this migration changes the view only.
DROP VIEW IF EXISTS turmeric.sessions_mv;

CREATE MATERIALIZED VIEW IF NOT EXISTS turmeric.sessions_mv TO turmeric.sessions AS
SELECT
    project_id,
    session_id,
    argMaxState(distinct_id, ts) AS distinct_id,
    minState(ts) AS `start`,
    maxState(ts) AS `end`,
    countState() AS event_count,
    sumState(toUInt64(event = '$pageview')) AS pageview_count,
    sumState(toUInt64(JSONExtractString(properties, '$event_type') != '')) AS autocapture_count,
    argMinState(JSONExtractString(properties, '$current_url'), ts) AS entry_url,
    argMaxState(JSONExtractString(properties, '$current_url'), ts) AS exit_url,
    max(expire_at) AS expire_at
FROM turmeric.events
GROUP BY project_id, session_id;

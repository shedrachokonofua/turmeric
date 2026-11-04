-- Orphan fence (spec §8.3, §11). A running attempt's query can still start
-- after its lease ended, but only before the lease deadline the executor sent
-- with it: ClickHouse refuses any later start. `orphan_not_before` is the
-- latest such deadline plus the fence, so an orphan is acknowledged only after
-- every start the guard allows has been killed. The fence is `ORPHAN_FENCE` in
-- turmeric-control; the backfill below uses the same ten seconds.
--
-- `orphan_not_before` is set exactly when `orphan_query_id` is, in the same
-- statements. The column is added before the constraint so existing orphans
-- get a fence rather than failing the check.

ALTER TABLE query_jobs ADD COLUMN orphan_not_before timestamptz;

UPDATE query_jobs
SET orphan_not_before = now() + interval '10 seconds'
WHERE orphan_query_id IS NOT NULL;

ALTER TABLE query_jobs
    ADD CONSTRAINT query_jobs_orphan_fence_matches_orphan CHECK (
        (orphan_query_id IS NULL) = (orphan_not_before IS NULL)
    );

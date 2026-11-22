-- A replay chunk authenticated by a token user had no person id, so person
-- erasure could not find the session when no event row existed. The column
-- is empty for a chunk uploaded without a token user. Existing rows default
-- to empty and stay undiscoverable, which is what they were.

ALTER TABLE turmeric.replay_index
    ADD COLUMN IF NOT EXISTS distinct_id String DEFAULT '';

-- Per-project data-change marker for the query result cache (spec §11).
-- Each column is a generation, not a timestamp: a write bumps it whether or
-- not the written event is older than the previous maximum. A reader compares
-- the four generations it cached against the current row and misses when any
-- differs. Absence of a row is generation 0 on every column.
--
-- `events` advances when an event row is stored. `identity` advances when a
-- person mapping is stored, which is what a dictionary reload later exposes.
-- `definitions` advances on a definition mutation, including a lookup-row
-- change and a tombstone. `settings` advances when project settings change,
-- timezone included. Item 132's erasure of events or identity calls the same
-- advance rather than a second invalidation path.

CREATE TABLE project_data_marks (
    project_id uuid PRIMARY KEY REFERENCES projects(id) ON DELETE CASCADE,
    events bigint NOT NULL DEFAULT 0 CHECK (events >= 0),
    identity bigint NOT NULL DEFAULT 0 CHECK (identity >= 0),
    definitions bigint NOT NULL DEFAULT 0 CHECK (definitions >= 0),
    settings bigint NOT NULL DEFAULT 0 CHECK (settings >= 0)
);

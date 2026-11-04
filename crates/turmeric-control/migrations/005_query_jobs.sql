-- Durable query jobs (spec §8.3, §11). A job is queued, then leased once per
-- attempt (running), then succeeded or failed; queued and running jobs may
-- also become cancelled. The lease columns are set exactly while running.
--
-- `ch_query_id` is the ClickHouse query id of the latest attempt, written in
-- the same statement that grants its lease. When a running attempt is
-- abandoned (cancelled, or its lease expired) that id moves to
-- `orphan_query_id`, which blocks leasing the job until a runner acknowledges
-- the kill. `orphan_query_id` counts against the project and global caps.

ALTER TABLE project_settings
    ADD COLUMN max_concurrent_queries integer NOT NULL DEFAULT 4
    CHECK (max_concurrent_queries BETWEEN 1 AND 1000);

-- Singleton: the global cap and the lease-grant counter that orders
-- least-recently-served project selection.
CREATE TABLE query_scheduler (
    id smallint PRIMARY KEY CHECK (id = 1),
    max_concurrent_queries integer NOT NULL DEFAULT 16
        CHECK (max_concurrent_queries BETWEEN 1 AND 10000),
    claim_sequence bigint NOT NULL DEFAULT 0 CHECK (claim_sequence >= 0)
);
INSERT INTO query_scheduler (id) VALUES (1);

-- The `query_scheduler` value of each project's most recent lease grant.
-- Projects without a row have never been served.
CREATE TABLE query_project_turns (
    project_id uuid PRIMARY KEY REFERENCES projects (id) ON DELETE CASCADE,
    last_claim bigint NOT NULL CHECK (last_claim > 0)
);

CREATE TABLE query_jobs (
    id uuid PRIMARY KEY,
    project_id uuid NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
    principal text NOT NULL CHECK (length(btrim(principal)) > 0),
    insight jsonb NOT NULL CHECK (jsonb_typeof(insight) = 'object'),
    -- SHA-256 hex of the insight's compact JSON with sorted keys.
    spec_hash text NOT NULL CHECK (spec_hash ~ '^[0-9a-f]{64}$'),
    state text NOT NULL CHECK (state IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')),
    -- Leases granted so far.
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    lease_owner text,
    lease_token uuid,
    lease_expires_at timestamptz,
    ch_query_id text,
    orphan_query_id text,
    -- Compact JSON is at most 1 MiB, enforced by the library. The stored jsonb
    -- text adds separator spaces, so this backstop allows twice that.
    result jsonb CHECK (result IS NULL OR octet_length(result::text) <= 2097152),
    -- An RFC 9457 problem document.
    error jsonb CHECK (error IS NULL OR jsonb_typeof(error) = 'object'),
    created_at timestamptz NOT NULL DEFAULT now(),
    -- Start of the latest attempt.
    started_at timestamptz,
    finished_at timestamptz,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT query_jobs_lease_matches_running CHECK (
        (state = 'running') = (lease_token IS NOT NULL)
        AND (lease_token IS NULL) = (lease_owner IS NULL)
        AND (lease_token IS NULL) = (lease_expires_at IS NULL)
    ),
    CONSTRAINT query_jobs_running_has_query_id CHECK (state <> 'running' OR ch_query_id IS NOT NULL),
    CONSTRAINT query_jobs_orphan_not_running CHECK (orphan_query_id IS NULL OR state <> 'running'),
    CONSTRAINT query_jobs_finished_when_terminal CHECK (
        (state IN ('succeeded', 'failed', 'cancelled')) = (finished_at IS NOT NULL)
    ),
    CONSTRAINT query_jobs_result_only_when_succeeded CHECK ((result IS NOT NULL) = (state = 'succeeded')),
    CONSTRAINT query_jobs_error_only_when_failed CHECK ((error IS NOT NULL) = (state = 'failed')),
    CONSTRAINT query_jobs_started_when_attempted CHECK ((attempts = 0) = (started_at IS NULL))
);

-- Candidate selection: the oldest queued job of each project.
CREATE INDEX query_jobs_queued ON query_jobs (project_id, created_at, id)
    WHERE state = 'queued';
-- Occupancy: running attempts and unacknowledged orphans, per project.
CREATE INDEX query_jobs_occupying ON query_jobs (project_id)
    WHERE state = 'running' OR orphan_query_id IS NOT NULL;
-- Expiry recovery.
CREATE INDEX query_jobs_lease_expiry ON query_jobs (lease_expires_at)
    WHERE state = 'running';
-- Orphan kills, oldest first.
CREATE INDEX query_jobs_orphans ON query_jobs (updated_at, id)
    WHERE orphan_query_id IS NOT NULL;

-- Person erasure requests (spec §9, §17). A request is pending until its
-- off-peak window, then leased (running) through replay-key shred, lightweight
-- deletes and identity removal, then done or failed. The lease columns are set
-- exactly while running. `phase` is the step a resumed lease continues from:
-- replay keys are destroyed before `delete_after`; event rows are removed only
-- once that time has passed; identity mappings are removed last, under the
-- same project lock the identity writer uses.
--
-- `subject` is the requested distinct_id or person_id. `resolved_ids` and
-- `session_ids` are filled on the first lease and reused, so a restart does
-- not rediscover a link a concurrent identify created after the request, and
-- does not reshred a session already listed. `counts` is the closed progress
-- object the status route returns.

CREATE TABLE erasures (
    id uuid PRIMARY KEY,
    project_id uuid NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
    principal text NOT NULL CHECK (length(btrim(principal)) BETWEEN 1 AND 256),
    subject_kind text NOT NULL CHECK (subject_kind IN ('distinct_id', 'person_id')),
    subject text NOT NULL CHECK (length(subject) BETWEEN 1 AND 4096),
    -- SHA-256 hex of `subject`. The live-request uniqueness index uses this,
    -- not the subject: a btree entry holds at most 2704 bytes, and a valid
    -- 4096-byte identifier need not compress.
    subject_digest text NOT NULL CHECK (subject_digest ~ '^[0-9a-f]{64}$'),
    state text NOT NULL CHECK (state IN ('pending', 'running', 'done', 'failed')),
    phase text NOT NULL CHECK (phase IN ('pending', 'replay_keys', 'events', 'identity', 'done')),
    resolved_ids text[] NOT NULL DEFAULT '{}',
    session_ids text[] NOT NULL DEFAULT '{}',
    counts jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(counts) = 'object'),
    delete_after timestamptz NOT NULL,
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    lease_owner text,
    lease_token uuid,
    lease_expires_at timestamptz,
    error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    started_at timestamptz,
    finished_at timestamptz,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT erasures_lease_matches_running CHECK (
        (state = 'running') = (lease_token IS NOT NULL)
        AND (lease_token IS NULL) = (lease_owner IS NULL)
        AND (lease_token IS NULL) = (lease_expires_at IS NULL)
    ),
    CONSTRAINT erasures_finished_when_terminal CHECK (
        (state IN ('done', 'failed')) = (finished_at IS NOT NULL)
    ),
    CONSTRAINT erasures_error_only_when_failed CHECK ((error IS NOT NULL) = (state = 'failed')),
    CONSTRAINT erasures_started_when_attempted CHECK ((attempts = 0) = (started_at IS NULL)),
    CONSTRAINT erasures_phase_matches_state CHECK (
        (state = 'pending' AND phase IN ('pending', 'replay_keys', 'events', 'identity'))
        OR (state = 'running' AND phase IN ('replay_keys', 'events', 'identity'))
        OR (state = 'done' AND phase = 'done')
        OR state = 'failed'
    )
);

-- One live request per subject. A repeated POST returns this row. The digest
-- is 64 bytes, so an incompressible subject of the full 4096 bytes indexes.
CREATE UNIQUE INDEX erasures_live_subject
    ON erasures (project_id, subject_kind, subject_digest)
    WHERE state IN ('pending', 'running');

-- Claim: the oldest request whose window has opened.
CREATE INDEX erasures_due ON erasures (delete_after, created_at, id)
    WHERE state = 'pending';

CREATE INDEX erasures_lease_expiry ON erasures (lease_expires_at)
    WHERE state = 'running';

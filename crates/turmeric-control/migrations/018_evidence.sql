-- Preserve legacy definitions for review without executing their old prompts.
ALTER TABLE ai_scanners ALTER COLUMN executor SET DEFAULT 'deterministic';
UPDATE ai_scanners SET executor = 'deterministic', enabled = false
WHERE executor <> 'deterministic';

CREATE TABLE detectors (
    project_id uuid REFERENCES projects ON DELETE CASCADE,
    kind text,
    enabled boolean NOT NULL DEFAULT true,
    PRIMARY KEY (project_id, kind)
);

CREATE TABLE findings (
    id uuid PRIMARY KEY,
    project_id uuid NOT NULL REFERENCES projects ON DELETE CASCADE,
    category text NOT NULL,
    status text NOT NULL DEFAULT 'detected' CHECK (status IN
        ('detected','confirmed','monitoring','resolved','reopened','dismissed','insufficient_evidence')),
    impact jsonb NOT NULL,
    release text NOT NULL,
    session_id text,
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (project_id, category)
);

CREATE TABLE finding_occurrences (
    finding_id uuid REFERENCES findings ON DELETE CASCADE,
    window_end timestamptz,
    impact jsonb NOT NULL,
    PRIMARY KEY (finding_id, window_end)
);

CREATE TABLE investigations (
    id uuid PRIMARY KEY,
    project_id uuid NOT NULL REFERENCES projects ON DELETE CASCADE,
    finding_id uuid REFERENCES findings ON DELETE CASCADE,
    session_id text,
    question text NOT NULL,
    runtime_kind text NOT NULL,
    external_run_id text,
    status text NOT NULL CHECK (status IN ('queued','running','completed','failed','cancelled')),
    report_json jsonb,
    evidence_refs jsonb NOT NULL,
    calls integer NOT NULL DEFAULT 0,
    deadline timestamptz NOT NULL,
    verified boolean NOT NULL DEFAULT false,
    error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX investigations_pending ON investigations (runtime_kind, updated_at)
    WHERE status IN ('queued','running');
CREATE INDEX investigations_session ON investigations (project_id, session_id);

CREATE TABLE otel_export (
    project_id uuid PRIMARY KEY REFERENCES projects ON DELETE CASCADE,
    settings jsonb NOT NULL,
    last_window timestamptz
);

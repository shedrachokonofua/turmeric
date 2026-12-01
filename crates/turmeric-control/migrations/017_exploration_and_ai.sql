-- Phase 3 & Phase 4 workspace entities: saved insights, dashboards,
-- annotations, cohorts, alerts, AI scanners/scouts, calibration ratings,
-- and browser OIDC sessions.

CREATE TABLE IF NOT EXISTS saved_insights (
    id          UUID PRIMARY KEY,
    project_id  UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    name        TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    kind        TEXT NOT NULL,
    query       JSONB NOT NULL,
    created_by  TEXT NOT NULL DEFAULT '',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS saved_insights_project_idx ON saved_insights (project_id, updated_at DESC);

CREATE TABLE IF NOT EXISTS dashboards (
    id          UUID PRIMARY KEY,
    project_id  UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    name        TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    layout      JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_by  TEXT NOT NULL DEFAULT '',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS dashboards_project_idx ON dashboards (project_id, updated_at DESC);

CREATE TABLE IF NOT EXISTS annotations (
    id           UUID PRIMARY KEY,
    project_id   UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    dashboard_id UUID REFERENCES dashboards(id) ON DELETE CASCADE,
    ts           TIMESTAMPTZ NOT NULL,
    title        TEXT NOT NULL,
    body         TEXT NOT NULL DEFAULT '',
    kind         TEXT NOT NULL DEFAULT 'manual',
    created_by   TEXT NOT NULL DEFAULT '',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS annotations_project_ts_idx ON annotations (project_id, ts DESC);

CREATE TABLE IF NOT EXISTS cohorts (
    id          UUID PRIMARY KEY,
    project_id  UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    name        TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    definition  JSONB NOT NULL,
    created_by  TEXT NOT NULL DEFAULT '',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS cohorts_project_idx ON cohorts (project_id, updated_at DESC);

CREATE TABLE IF NOT EXISTS alerts (
    id            UUID PRIMARY KEY,
    project_id    UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    name          TEXT NOT NULL,
    kind          TEXT NOT NULL,
    config        JSONB NOT NULL,
    webhook_url   TEXT NOT NULL DEFAULT '',
    enabled       BOOLEAN NOT NULL DEFAULT true,
    last_fired_at TIMESTAMPTZ,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS alerts_project_idx ON alerts (project_id, updated_at DESC);

CREATE TABLE IF NOT EXISTS alert_events (
    id         UUID PRIMARY KEY,
    alert_id   UUID NOT NULL REFERENCES alerts(id) ON DELETE CASCADE,
    project_id UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    fired_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    severity   TEXT NOT NULL DEFAULT 'warning',
    summary    TEXT NOT NULL,
    payload    JSONB NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS alert_events_project_idx ON alert_events (project_id, fired_at DESC);

CREATE TABLE IF NOT EXISTS ai_scanners (
    id               UUID PRIMARY KEY,
    project_id       UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    name             TEXT NOT NULL,
    kind             TEXT NOT NULL,
    prompt           TEXT NOT NULL DEFAULT '',
    executor         TEXT NOT NULL DEFAULT 'direct',
    model            TEXT NOT NULL DEFAULT '',
    enabled          BOOLEAN NOT NULL DEFAULT true,
    sample_rate      DOUBLE PRECISION NOT NULL DEFAULT 1.0,
    max_budget_cents INTEGER NOT NULL DEFAULT 500,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ai_scanners_project_idx ON ai_scanners (project_id, updated_at DESC);

CREATE TABLE IF NOT EXISTS ai_scanner_results (
    id                 UUID PRIMARY KEY,
    scanner_id         UUID NOT NULL REFERENCES ai_scanners(id) ON DELETE CASCADE,
    project_id         UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    session_id         TEXT NOT NULL,
    score              DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    severity           TEXT NOT NULL DEFAULT 'info',
    title              TEXT NOT NULL,
    summary            TEXT NOT NULL,
    evidence           JSONB NOT NULL DEFAULT '[]'::jsonb,
    pii_redacted       BOOLEAN NOT NULL DEFAULT true,
    cost_cents         INTEGER NOT NULL DEFAULT 0,
    calibration_rating TEXT,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ai_scanner_results_project_idx ON ai_scanner_results (project_id, created_at DESC);

CREATE TABLE IF NOT EXISTS oidc_sessions (
    token_hash  BYTEA PRIMARY KEY,
    org_id      UUID NOT NULL REFERENCES orgs(id) ON DELETE CASCADE,
    member_id   UUID,
    subject     TEXT NOT NULL,
    email       TEXT NOT NULL DEFAULT '',
    role        TEXT NOT NULL DEFAULT 'viewer',
    expires_at  TIMESTAMPTZ NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS oidc_sessions_expires_idx ON oidc_sessions (expires_at);

-- The Postgres control plane. `schema_migrations` is created by the library;
-- every other statement runs exactly once, in version order.

CREATE TABLE orgs (
    id uuid PRIMARY KEY,
    slug text NOT NULL UNIQUE,
    name text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT orgs_slug_format CHECK (slug ~ '^[a-z0-9_-]{1,64}$'),
    CONSTRAINT orgs_name_present CHECK (name <> '')
);

CREATE TABLE projects (
    id uuid PRIMARY KEY,
    org_id uuid NOT NULL REFERENCES orgs (id) ON DELETE CASCADE,
    slug text NOT NULL,
    name text NOT NULL,
    -- The exact string stored in ClickHouse `project_id`; edge config serves it
    -- as the response's `project` field.
    ch_project_id text NOT NULL UNIQUE,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT projects_slug_format CHECK (slug ~ '^[a-z0-9_-]{1,64}$'),
    CONSTRAINT projects_name_present CHECK (name <> ''),
    CONSTRAINT projects_ch_project_id_format CHECK (ch_project_id ~ '^[a-z0-9_-]{1,64}$'),
    UNIQUE (org_id, slug)
);

CREATE TABLE project_origins (
    project_id uuid NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
    origin text NOT NULL,
    PRIMARY KEY (project_id, origin)
);

CREATE TABLE project_settings (
    project_id uuid PRIMARY KEY REFERENCES projects (id) ON DELETE CASCADE,
    retention_days integer NOT NULL,
    network_retention_days integer NOT NULL,
    token_ttl_secs integer NOT NULL,
    edge_config_max_age_secs integer NOT NULL,
    consent_mode text NOT NULL,
    remote_config_version integer NOT NULL,
    -- Exactly the fourteen keys spec/edge.md defines.
    remote_config jsonb NOT NULL,
    -- NULL means unlimited.
    max_events_per_day bigint,
    max_replay_bytes_per_day bigint,
    max_network_body_bytes_per_day bigint,
    max_console_records_per_day bigint
);

CREATE TABLE signing_keys (
    project_id uuid NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
    kid text NOT NULL,
    key_bytes bytea NOT NULL,
    active boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (project_id, kid)
);

-- Exactly one active key per project: rotation inserts the new key and marks
-- the previous one inactive in the same transaction.
CREATE UNIQUE INDEX signing_keys_one_active
    ON signing_keys (project_id)
    WHERE active;

CREATE TABLE edge_credentials (
    id uuid PRIMARY KEY,
    project_id uuid NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
    name text NOT NULL,
    secret_hash bytea NOT NULL UNIQUE,
    created_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz,
    CONSTRAINT edge_credentials_name_present CHECK (name <> '')
);

CREATE INDEX edge_credentials_project ON edge_credentials (project_id);

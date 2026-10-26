CREATE TABLE members (
    id uuid PRIMARY KEY,
    org_id uuid NOT NULL REFERENCES orgs(id) ON DELETE CASCADE,
    user_id text NOT NULL,
    email text NOT NULL,
    role text NOT NULL CHECK (role IN ('owner','admin','member','viewer')),
    UNIQUE (org_id, user_id),
    UNIQUE (org_id, id)
);
CREATE TABLE service_accounts (
    id uuid PRIMARY KEY,
    org_id uuid NOT NULL REFERENCES orgs(id) ON DELETE CASCADE,
    name text NOT NULL,
    disabled boolean NOT NULL DEFAULT false,
    UNIQUE (org_id, name),
    UNIQUE (org_id, id)
);
ALTER TABLE projects ADD UNIQUE (org_id, id);
CREATE TABLE api_tokens (
    id uuid PRIMARY KEY,
    prefix text NOT NULL CHECK (length(prefix) = 8),
    token_hash bytea NOT NULL UNIQUE CHECK (octet_length(token_hash) = 32),
    org_id uuid NOT NULL REFERENCES orgs(id) ON DELETE CASCADE,
    member_id uuid,
    service_account_id uuid,
    platform boolean NOT NULL DEFAULT false,
    project_id uuid,
    scopes text[] NOT NULL CHECK (scopes <@ ARRAY['projects:read','projects:write','events:read','replay:read','replay:shred','sourcemaps:write','members:write','tokens:write','audit:read','metering:read','definition:read','definition:write']::text[]),
    min_role text NOT NULL CHECK (min_role IN ('owner','admin','member','viewer')),
    expires_at timestamptz,
    last_used_at timestamptz,
    revoked_at timestamptz,
    CHECK (num_nonnulls(member_id, service_account_id) + platform::integer = 1),
    FOREIGN KEY (org_id, member_id) REFERENCES members(org_id, id) ON DELETE CASCADE,
    FOREIGN KEY (org_id, service_account_id) REFERENCES service_accounts(org_id, id) ON DELETE CASCADE,
    FOREIGN KEY (org_id, project_id) REFERENCES projects(org_id, id) ON DELETE CASCADE
);
CREATE INDEX api_tokens_prefix ON api_tokens(prefix);
CREATE TABLE audit_log (
    id bigserial PRIMARY KEY,
    at timestamptz NOT NULL DEFAULT now(),
    org_id uuid REFERENCES orgs(id),
    project_id uuid REFERENCES projects(id),
    actor_type text NOT NULL CHECK (actor_type IN ('member','service_account','platform')),
    actor_id text NOT NULL,
    action text NOT NULL,
    resource_type text NOT NULL,
    resource_id uuid NOT NULL,
    details jsonb NOT NULL
);
CREATE INDEX audit_log_org_at ON audit_log(org_id, at, id);

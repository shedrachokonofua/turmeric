-- Retain identities and versions across deletion/recreation for mirror workers.
CREATE TABLE definitions (
    id uuid PRIMARY KEY,
    project_id uuid NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    kind text NOT NULL CHECK (kind IN ('virtual-events', 'property-rules', 'lookup-tables', 'endpoint-patterns')),
    name text NOT NULL CHECK (length(btrim(name)) > 0),
    definition jsonb NOT NULL CHECK (jsonb_typeof(definition) = 'object'),
    version bigint NOT NULL CHECK (version > 0),
    updated_at timestamptz NOT NULL,
    deleted boolean NOT NULL DEFAULT false,
    UNIQUE (project_id, kind, name)
);
CREATE INDEX definitions_poll ON definitions(project_id, updated_at, id);
CREATE TABLE definition_lookup_rows (
    definition_id uuid NOT NULL REFERENCES definitions(id) ON DELETE CASCADE,
    key text NOT NULL,
    value jsonb NOT NULL,
    version bigint NOT NULL CHECK (version > 0),
    deleted boolean NOT NULL DEFAULT false,
    PRIMARY KEY (definition_id, key)
);

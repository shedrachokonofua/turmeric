-- Access policies and assignments (spec §10, §11). Policies are append-only
-- documents with one stable id and increasing versions; a deletion appends a
-- tombstone version. Assignments are append-only events whose latest event per
-- (project, subject, policy) is the current binding. Composite foreign keys
-- prove the policy belongs to the binding project and the project belongs to
-- the binding org; a trigger proves the subject row belongs to that org.
--
-- No row in these tables is updated or deleted. A member can be removed; the
-- historical binding stays and a later resolver refuses to resolve a subject
-- that no longer exists. A policy id is never reused, so an authority identity
-- cannot be resurrected.

CREATE TABLE access_policies (
    id uuid PRIMARY KEY,
    project_id uuid NOT NULL REFERENCES projects(id) ON DELETE RESTRICT,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (project_id, id)
);

CREATE TABLE access_policy_versions (
    policy_id uuid NOT NULL REFERENCES access_policies(id) ON DELETE RESTRICT,
    version bigint NOT NULL CHECK (version > 0),
    document jsonb,
    deleted boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (policy_id, version),
    CONSTRAINT access_policy_versions_document_matches_tombstone CHECK (
        (deleted AND document IS NULL)
        OR (NOT deleted AND document IS NOT NULL)
    ),
    CONSTRAINT access_policy_versions_document_is_object CHECK (
        document IS NULL OR jsonb_typeof(document) = 'object'
    )
);

CREATE TABLE access_policy_bindings (
    id uuid PRIMARY KEY,
    sequence bigserial NOT NULL UNIQUE,
    project_id uuid NOT NULL,
    org_id uuid NOT NULL,
    subject_type text NOT NULL CHECK (subject_type IN ('member', 'service_account')),
    subject_id uuid NOT NULL,
    policy_id uuid NOT NULL,
    action text NOT NULL CHECK (action IN ('assign', 'unassign')),
    created_at timestamptz NOT NULL DEFAULT now(),
    actor_type text NOT NULL CHECK (
        actor_type IN ('member', 'service_account', 'platform')
    ),
    actor_id text NOT NULL,
    FOREIGN KEY (org_id, project_id) REFERENCES projects(org_id, id) ON DELETE RESTRICT,
    FOREIGN KEY (project_id, policy_id) REFERENCES access_policies(project_id, id)
        ON DELETE RESTRICT
);

CREATE INDEX access_policy_bindings_subject
    ON access_policy_bindings
       (project_id, subject_type, subject_id, policy_id, sequence DESC);

-- A binding may only name a member row or service account in the project's
-- org. The subject row is read live, so deleting it later leaves the historical
-- event but no subject can resolve through it.
CREATE FUNCTION access_policy_binding_subject_in_org() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.subject_type = 'member' THEN
        PERFORM 1 FROM members WHERE org_id = NEW.org_id AND id = NEW.subject_id;
    ELSE
        PERFORM 1 FROM service_accounts WHERE org_id = NEW.org_id AND id = NEW.subject_id;
    END IF;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'access policy binding subject is not in the project organisation'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER access_policy_bindings_subject_in_org
    BEFORE INSERT ON access_policy_bindings
    FOR EACH ROW EXECUTE FUNCTION access_policy_binding_subject_in_org();

-- Append-only applies to the policy identity, every stored version and every
-- binding event, including direct SQL. `TRUNCATE` needs a statement trigger.
CREATE FUNCTION access_policy_rows_are_append_only() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only', TG_TABLE_NAME USING ERRCODE = '55000';
END;
$$;

CREATE TRIGGER access_policies_append_only_update_delete
    BEFORE UPDATE OR DELETE ON access_policies
    FOR EACH ROW EXECUTE FUNCTION access_policy_rows_are_append_only();
CREATE TRIGGER access_policies_append_only_truncate
    BEFORE TRUNCATE ON access_policies
    FOR EACH STATEMENT EXECUTE FUNCTION access_policy_rows_are_append_only();

CREATE TRIGGER access_policy_versions_append_only_update_delete
    BEFORE UPDATE OR DELETE ON access_policy_versions
    FOR EACH ROW EXECUTE FUNCTION access_policy_rows_are_append_only();
CREATE TRIGGER access_policy_versions_append_only_truncate
    BEFORE TRUNCATE ON access_policy_versions
    FOR EACH STATEMENT EXECUTE FUNCTION access_policy_rows_are_append_only();

CREATE TRIGGER access_policy_bindings_append_only_update_delete
    BEFORE UPDATE OR DELETE ON access_policy_bindings
    FOR EACH ROW EXECUTE FUNCTION access_policy_rows_are_append_only();
CREATE TRIGGER access_policy_bindings_append_only_truncate
    BEFORE TRUNCATE ON access_policy_bindings
    FOR EACH STATEMENT EXECUTE FUNCTION access_policy_rows_are_append_only();

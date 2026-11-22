-- The IaC surface (spec §11). Every control resource carries a `version`, the
-- source of its strong ETag: it starts at 1 and every change to the resource's
-- representation, including changes to child state it embeds, increments it in
-- the same transaction. `managed_by` is the owner tag an IaC tool sets; while it
-- is non-null, mutations must present it as `X-Turmeric-Managed-By`.
--
-- Forward-only: an applied migration is never edited. Corrections are new files.

-- A pre-upgrade hook runs while old replicas serve traffic, and the Job has
-- backoffLimit 0: a busy table fails the deploy rather than stalling ingest.
-- Every table this migration touches is locked in one statement with NOWAIT,
-- so a live transaction fails the attempt before any lock is held and no read
-- ever queues behind an exclusive request. The migrator rolls the attempt back
-- and retries a bounded number of times; nothing is held across the backoff.
-- With the whole set held, the DDL below cannot wait, and it is metadata-only
-- (fast defaults, NOT VALID constraints and triggers), so readers are blocked
-- only for that short section. A per-statement lock_timeout would still let
-- one queued ALTER queue the next, which is why the lock set is taken first.
LOCK TABLE orgs, projects, project_origins, project_settings, members,
    service_accounts, api_tokens, signing_keys, edge_credentials, definitions
    IN ACCESS EXCLUSIVE MODE NOWAIT;

-- The format checks are NOT VALID: they enforce every new write immediately, and
-- 012 validates the existing rows in its own transaction, so this migration does
-- not hold the ADD COLUMN lock while scanning a large table.
ALTER TABLE orgs
    ADD COLUMN version bigint NOT NULL DEFAULT 1,
    ADD COLUMN managed_by text;
ALTER TABLE orgs
    ADD CONSTRAINT orgs_version_positive CHECK (version > 0) NOT VALID,
    ADD CONSTRAINT orgs_managed_by_format
        CHECK (managed_by IS NULL OR managed_by ~ '^[a-z0-9_-]{1,64}$') NOT VALID;

ALTER TABLE projects
    ADD COLUMN version bigint NOT NULL DEFAULT 1,
    ADD COLUMN managed_by text;
ALTER TABLE projects
    ADD CONSTRAINT projects_version_positive CHECK (version > 0) NOT VALID,
    ADD CONSTRAINT projects_managed_by_format
        CHECK (managed_by IS NULL OR managed_by ~ '^[a-z0-9_-]{1,64}$') NOT VALID;

ALTER TABLE members
    ADD COLUMN version bigint NOT NULL DEFAULT 1,
    ADD COLUMN managed_by text;
ALTER TABLE members
    ADD CONSTRAINT members_version_positive CHECK (version > 0) NOT VALID,
    ADD CONSTRAINT members_managed_by_format
        CHECK (managed_by IS NULL OR managed_by ~ '^[a-z0-9_-]{1,64}$') NOT VALID;

-- A deleted member is a tombstone: the row keeps its id and version sequence, so a
-- recreated subject never restarts at version 1 and a stale precondition cannot
-- match the replacement. Reads and lists exclude tombstones.
ALTER TABLE members ADD COLUMN deleted_at timestamptz;

ALTER TABLE service_accounts
    ADD COLUMN version bigint NOT NULL DEFAULT 1,
    ADD COLUMN managed_by text;
ALTER TABLE service_accounts
    ADD CONSTRAINT service_accounts_version_positive CHECK (version > 0) NOT VALID,
    ADD CONSTRAINT service_accounts_managed_by_format
        CHECK (managed_by IS NULL OR managed_by ~ '^[a-z0-9_-]{1,64}$') NOT VALID;

ALTER TABLE api_tokens
    ADD COLUMN version bigint NOT NULL DEFAULT 1,
    ADD COLUMN managed_by text;
ALTER TABLE api_tokens
    ADD CONSTRAINT api_tokens_version_positive CHECK (version > 0) NOT VALID,
    ADD CONSTRAINT api_tokens_managed_by_format
        CHECK (managed_by IS NULL OR managed_by ~ '^[a-z0-9_-]{1,64}$') NOT VALID;

ALTER TABLE signing_keys
    ADD COLUMN version bigint NOT NULL DEFAULT 1,
    ADD COLUMN managed_by text;
ALTER TABLE signing_keys
    ADD CONSTRAINT signing_keys_version_positive CHECK (version > 0) NOT VALID,
    ADD CONSTRAINT signing_keys_managed_by_format
        CHECK (managed_by IS NULL OR managed_by ~ '^[a-z0-9_-]{1,64}$') NOT VALID;

-- A revoked kid is kept as a tombstone: its version never restarts, so a stale
-- precondition cannot match a later key of the same kid, and ingest caches that
-- still verify the old material are never handed a different key under that kid.
ALTER TABLE signing_keys ADD COLUMN revoked_at timestamptz;

ALTER TABLE edge_credentials
    ADD COLUMN version bigint NOT NULL DEFAULT 1,
    ADD COLUMN managed_by text;
ALTER TABLE edge_credentials
    ADD CONSTRAINT edge_credentials_version_positive CHECK (version > 0) NOT VALID,
    ADD CONSTRAINT edge_credentials_managed_by_format
        CHECK (managed_by IS NULL OR managed_by ~ '^[a-z0-9_-]{1,64}$') NOT VALID;

-- definitions.version already exists and is bumped by every change.
ALTER TABLE definitions
    ADD COLUMN managed_by text;
ALTER TABLE definitions
    ADD CONSTRAINT definitions_managed_by_format
        CHECK (managed_by IS NULL OR managed_by ~ '^[a-z0-9_-]{1,64}$') NOT VALID;

-- The project aggregate's version (spec §11). The project read embeds origins, settings
-- and the active signing key, so every change to them moves `version` in the transaction
-- that makes it. These triggers do that for every writer, including an API replica from
-- before this migration, which never sets `version`. Within one transaction the first
-- change advances the version once and later changes do not: `version_txid` names the
-- transaction that last advanced it. A project inserted in a transaction counts as
-- advanced there, so its children do not bump it at creation.
ALTER TABLE projects ADD COLUMN version_txid bigint;

CREATE FUNCTION bump_project_version(pid uuid) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    UPDATE projects SET version = version + 1, version_txid = txid_current()
    WHERE id = pid AND version_txid IS DISTINCT FROM txid_current();
END;
$$;

CREATE FUNCTION projects_version_on_insert() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.version_txid := txid_current();
    RETURN NEW;
END;
$$;

CREATE TRIGGER projects_version_insert BEFORE INSERT ON projects
    FOR EACH ROW EXECUTE FUNCTION projects_version_on_insert();

CREATE FUNCTION projects_version_on_update() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF (NEW.slug, NEW.name, NEW.ch_project_id, NEW.managed_by)
        IS DISTINCT FROM (OLD.slug, OLD.name, OLD.ch_project_id, OLD.managed_by)
       AND NEW.version_txid IS DISTINCT FROM txid_current() THEN
        NEW.version := OLD.version + 1;
        NEW.version_txid := txid_current();
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER projects_version_update BEFORE UPDATE ON projects
    FOR EACH ROW EXECUTE FUNCTION projects_version_on_update();

CREATE FUNCTION project_children_version() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    pid uuid;
BEGIN
    IF TG_OP = 'UPDATE' AND OLD IS NOT DISTINCT FROM NEW THEN
        RETURN NULL;
    END IF;
    IF TG_OP = 'DELETE' THEN
        pid := OLD.project_id;
    ELSE
        pid := NEW.project_id;
    END IF;
    PERFORM bump_project_version(pid);
    RETURN NULL;
END;
$$;

CREATE TRIGGER project_origins_version AFTER INSERT OR UPDATE OR DELETE ON project_origins
    FOR EACH ROW EXECUTE FUNCTION project_children_version();

CREATE TRIGGER project_settings_version AFTER INSERT OR UPDATE OR DELETE ON project_settings
    FOR EACH ROW EXECUTE FUNCTION project_children_version();

-- Only the active key is part of the project document. Activating, deactivating and
-- changing the active key moves the version; adding or revoking an inactive key does not.
CREATE FUNCTION signing_keys_bump() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.active THEN
            PERFORM bump_project_version(NEW.project_id);
        END IF;
    ELSIF TG_OP = 'DELETE' THEN
        IF OLD.active THEN
            PERFORM bump_project_version(OLD.project_id);
        END IF;
    ELSIF (OLD.active OR NEW.active) AND OLD IS DISTINCT FROM NEW THEN
        PERFORM bump_project_version(NEW.project_id);
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER signing_keys_version AFTER INSERT OR UPDATE OR DELETE ON signing_keys
    FOR EACH ROW EXECUTE FUNCTION signing_keys_bump();


-- A managed resource is never deleted by a writer that did not present its marker.
-- The new writer sets `turmeric.managed_by` to the owner it checked; an old replica
-- sets nothing, so its physical delete fails instead of destroying the row. Managed
-- child tokens are guarded the same way: their own markers were checked by the new
-- writer, which revokes them before tombstoning the member.
CREATE FUNCTION members_guard_managed_tokens() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.managed_by IS NOT NULL
       AND coalesce(current_setting('turmeric.managed_by', true), '') <> OLD.managed_by THEN
        RAISE EXCEPTION 'member % is managed by %; present its marker', OLD.id, OLD.managed_by;
    END IF;
    IF EXISTS (
        SELECT 1 FROM api_tokens WHERE member_id = OLD.id AND managed_by IS NOT NULL
    ) THEN
        RAISE EXCEPTION 'member % has api tokens owned by an IaC tool; revoke them first', OLD.id;
    END IF;
    RETURN OLD;
END;
$$;

CREATE TRIGGER members_managed_tokens BEFORE DELETE ON members
    FOR EACH ROW EXECUTE FUNCTION members_guard_managed_tokens();

-- An old replica can insert a token after the member was tombstoned: its foreign key
-- still matches. Refuse any token whose member is not live.
CREATE FUNCTION api_tokens_guard_live_member() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.member_id IS NOT NULL AND EXISTS (
        SELECT 1 FROM members WHERE id = NEW.member_id AND deleted_at IS NOT NULL
    ) THEN
        RAISE EXCEPTION 'api token names a removed member';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER api_tokens_live_member BEFORE INSERT ON api_tokens
    FOR EACH ROW EXECUTE FUNCTION api_tokens_guard_live_member();


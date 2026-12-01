-- Member identity and the token guard during the rolling upgrade (spec §10,
-- §11). 011 made removal a tombstone and revives a re-added subject on the same
-- row, which lets a revived member inherit the access-policy bindings of the
-- identity that was removed. 008 is explicit that a historical binding stays
-- inert and an authority identity cannot be resurrected, so a re-added subject
-- is a new member with a new id: the tombstone keeps the old id forever and its
-- bindings never resolve again. The unique key therefore covers live members
-- only.
--
-- Forward-only: an applied migration is never edited. This file corrects 011 by
-- replacing its trigger function and relaxing its uniqueness, so databases that
-- already applied 011 and fresh databases converge on the same schema.

-- A token may only name a member that is live. The old guard read the member
-- without a lock, so an insert racing a removal saw the member as live, the
-- foreign key waited on the tombstone update (a non-key change, which does not
-- conflict with KEY SHARE) and the insert then committed for a removed member.
-- FOR SHARE makes the guard wait for the removal's row lock and re-read the
-- committed row, so the insert either lands before the removal (whose revocation
-- then sees it) or fails after it.
CREATE OR REPLACE FUNCTION api_tokens_guard_live_member() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    removed timestamptz;
BEGIN
    IF NEW.member_id IS NULL THEN
        RETURN NEW;
    END IF;
    SELECT deleted_at INTO removed FROM members WHERE id = NEW.member_id FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'api token names a member that does not exist';
    END IF;
    IF removed IS NOT NULL THEN
        RAISE EXCEPTION 'api token names a removed member';
    END IF;
    RETURN NEW;
END;
$$;

-- An old replica does not know about `version` or `managed_by`, so its role or
-- email change would leave the version untouched and a stale If-Match would
-- still match. Make any representation change from such a writer move the
-- version; the current writer already increments it, so this only fills the gap
-- during the rolling upgrade.
CREATE FUNCTION members_version_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF (NEW.role IS DISTINCT FROM OLD.role
        OR NEW.email IS DISTINCT FROM OLD.email
        OR NEW.managed_by IS DISTINCT FROM OLD.managed_by
        OR NEW.deleted_at IS DISTINCT FROM OLD.deleted_at)
       AND NEW.version <= OLD.version THEN
        NEW.version := OLD.version + 1;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER members_version_guard BEFORE UPDATE ON members
    FOR EACH ROW EXECUTE FUNCTION members_version_guard();

-- Only live members share a subject. Tombstones keep their user_id for audit
-- and never resolve again; a re-added subject gets a new member row and id.
ALTER TABLE members DROP CONSTRAINT members_org_id_user_id_key;
CREATE UNIQUE INDEX members_org_id_user_id_live
    ON members (org_id, user_id) WHERE deleted_at IS NULL;

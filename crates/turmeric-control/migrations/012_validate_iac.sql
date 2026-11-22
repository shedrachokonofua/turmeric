-- Runs after 011 commits, so the ACCESS EXCLUSIVE locks of the column and
-- trigger DDL are already released. These scans take only AccessShare locks,
-- and the constraint validations take SHARE UPDATE EXCLUSIVE, which does not
-- block reads or writes.

CREATE FUNCTION subject_uuid_hex(subject text) RETURNS text
LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE
        WHEN subject ~* '^[0-9a-f]{32}$'
          OR subject ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
          OR subject ~* '^\{[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\}$'
          OR subject ~* '^urn:uuid:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
        THEN lower(regexp_replace(subject, '^urn:uuid:|[{}-]', '', 'gi'))
    END
$$;

-- A path reference splits into a UUID id and a natural key, and resolution prefers
-- the id. A stored natural key that parses as a UUID could therefore redirect its
-- path once any row takes that id, and could be shadowed by a later create. Every
-- such key except a member's external subject is refused until it is renamed.
DO $$
DECLARE
    clash record;
BEGIN
    SELECT o.slug INTO clash
    FROM orgs o
    WHERE subject_uuid_hex(o.slug) IS NOT NULL
    LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'org slug % parses as a UUID; rename it before this migration',
            clash.slug;
    END IF;

    SELECT p.org_id, p.slug INTO clash
    FROM projects p
    WHERE subject_uuid_hex(p.slug) IS NOT NULL
    LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'project slug % in org % parses as a UUID; rename it before this migration',
            clash.slug, clash.org_id;
    END IF;

    SELECT a.org_id, a.name INTO clash
    FROM service_accounts a
    WHERE subject_uuid_hex(a.name) IS NOT NULL
    LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'service account name % in org % parses as a UUID; rename it before this migration',
            clash.name, clash.org_id;
    END IF;

    -- A deleted definition is a tombstone: its name is never resolved again, the API
    -- has no rename, and the row cannot be repaired through the API. Only live names
    -- can shadow a UUID reference, so tombstones do not fail the upgrade.
    SELECT d.project_id, d.name INTO clash
    FROM definitions d
    WHERE NOT d.deleted AND subject_uuid_hex(d.name) IS NOT NULL
    LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'definition name % in project % parses as a UUID; rename it before this migration',
            clash.name, clash.project_id;
    END IF;

    -- A member's subject is an external IdP value and may be UUID-shaped. It must only
    -- never equal another member's id, which id-first resolution would prefer.
    SELECT m.org_id, m.user_id INTO clash
    FROM members m
    JOIN members n ON n.org_id = m.org_id AND n.id <> m.id
    WHERE subject_uuid_hex(m.user_id) = replace(n.id::text, '-', '')
    LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'member user_id % in org % is the id of another member; repair it before this migration',
            clash.user_id, clash.org_id;
    END IF;
END;
$$;

ALTER TABLE orgs VALIDATE CONSTRAINT orgs_version_positive;
ALTER TABLE orgs VALIDATE CONSTRAINT orgs_managed_by_format;
ALTER TABLE projects VALIDATE CONSTRAINT projects_version_positive;
ALTER TABLE projects VALIDATE CONSTRAINT projects_managed_by_format;
ALTER TABLE members VALIDATE CONSTRAINT members_version_positive;
ALTER TABLE members VALIDATE CONSTRAINT members_managed_by_format;
ALTER TABLE service_accounts VALIDATE CONSTRAINT service_accounts_version_positive;
ALTER TABLE service_accounts VALIDATE CONSTRAINT service_accounts_managed_by_format;
ALTER TABLE api_tokens VALIDATE CONSTRAINT api_tokens_version_positive;
ALTER TABLE api_tokens VALIDATE CONSTRAINT api_tokens_managed_by_format;
ALTER TABLE signing_keys VALIDATE CONSTRAINT signing_keys_version_positive;
ALTER TABLE signing_keys VALIDATE CONSTRAINT signing_keys_managed_by_format;
ALTER TABLE edge_credentials VALIDATE CONSTRAINT edge_credentials_version_positive;
ALTER TABLE edge_credentials VALIDATE CONSTRAINT edge_credentials_managed_by_format;
ALTER TABLE definitions VALIDATE CONSTRAINT definitions_managed_by_format;

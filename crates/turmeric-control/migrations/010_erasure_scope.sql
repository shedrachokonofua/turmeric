-- Erasure scope (spec §9, §17). `erasure:write` creates a person-erasure
-- request; reading its status uses the same scope. The token scope set is
-- closed, so the CHECK that migration 007 wrote is widened here. Existing
-- tokens keep their scopes; no row changes.

ALTER TABLE api_tokens DROP CONSTRAINT api_tokens_scopes_check;

ALTER TABLE api_tokens ADD CONSTRAINT api_tokens_scopes_check CHECK (scopes <@ ARRAY[
    'projects:read','projects:write','events:read','replay:read','replay:shred',
    'sourcemaps:write','members:write','tokens:write','audit:read','metering:read',
    'definition:read','definition:write','query:read','query:write','erasure:write'
]::text[]);

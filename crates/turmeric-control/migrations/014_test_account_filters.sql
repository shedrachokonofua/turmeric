-- Per-project test-account rules (spec §10, §11): a typed PropertyFilter list,
-- the same shape insight filters use. Empty matches nobody, and a project with
-- no row has no rules.
--
-- They live in their own table rather than a `project_settings` column because
-- a patch rewrites the settings row: a version that predates this field
-- replaces it with an INSERT that omits the column, so a rolling upgrade would
-- reset the rules through the old replica. Older versions never touch this
-- table.
CREATE TABLE project_test_account_filters (
    project_id uuid PRIMARY KEY REFERENCES projects (id) ON DELETE CASCADE,
    filters jsonb NOT NULL
);

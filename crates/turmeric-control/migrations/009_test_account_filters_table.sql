-- Test-account rules move out of `project_settings` (spec §10, §11). A patch
-- rewrites the settings row, and a version that predates the column replaces
-- it with an INSERT that omits the column, so a rolling upgrade would reset
-- the rules through the old replica. They now live in a table older versions
-- never touch; a project with no row has no rules.
CREATE TABLE project_test_account_filters (
    project_id uuid PRIMARY KEY REFERENCES projects (id) ON DELETE CASCADE,
    filters jsonb NOT NULL
);

INSERT INTO project_test_account_filters (project_id, filters)
    SELECT project_id, test_account_filters
      FROM project_settings
     WHERE test_account_filters <> '[]'::jsonb;

ALTER TABLE project_settings DROP COLUMN test_account_filters;

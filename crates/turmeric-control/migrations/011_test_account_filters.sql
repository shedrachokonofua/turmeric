-- Per-project test-account rules (spec §10, §11). A typed PropertyFilter list,
-- the same shape insight filters use. Empty matches nobody. Existing projects
-- start empty, so turning filter_test_accounts on excludes nothing until a
-- project sets its own rules.
ALTER TABLE project_settings
    ADD COLUMN test_account_filters jsonb NOT NULL DEFAULT '[]'::jsonb;

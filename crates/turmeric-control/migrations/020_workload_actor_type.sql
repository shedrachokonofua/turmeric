-- Allow OIDC/JWT workload principals (`Actor::Workload`, kind `'workload'`)
-- to be recorded in `audit_log` and `access_policy_bindings`.
-- `api_tokens` intentionally keeps rejecting workloads; `subject_type` on
-- `access_policy_bindings` stays member/service_account because workloads
-- cannot carry access-policy assignments.

ALTER TABLE audit_log DROP CONSTRAINT IF EXISTS audit_log_actor_type_check;
ALTER TABLE audit_log ADD CONSTRAINT audit_log_actor_type_check
    CHECK (actor_type IN ('member', 'service_account', 'platform', 'workload'));

ALTER TABLE access_policy_bindings DROP CONSTRAINT IF EXISTS access_policy_bindings_actor_type_check;
ALTER TABLE access_policy_bindings ADD CONSTRAINT access_policy_bindings_actor_type_check
    CHECK (actor_type IN ('member', 'service_account', 'platform', 'workload'));

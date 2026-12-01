//! ClickHouse per-project read-only access (spec §10, §22).
//!
//! [`ensure_project`] idempotently provisions, for one control-plane project:
//!
//! - the shared settings profile `turmeric_ro` (read-only, bounded),
//! - the shared quota `turmeric_ro` (bounded reads per hour),
//! - the shared role `turmeric_ro` (explicit non-dictionary SELECT grants), and
//! - a per-project user `turmeric_ro_<ch_project_id>` bound to that profile,
//!   quota and role, plus a `FOR SELECT` row policy
//!   `USING project_id = '<ch_project_id>'` on every `turmeric.*` table.
//!
//! Tables are enumerated from `system.tables` on every call, so a table added
//! after the first provision is covered by the next one rather than silently
//! skipped. Materialized views have no storage of their own and the
//! aggregating `sessions` table is covered directly, so views are not
//! policy targets.
//!
//! # Passwords
//!
//! [`ensure_project_once`] is the routine path: it creates a missing user,
//! applies its row policies, profile and quota, and leaves an existing user's
//! password unchanged. It returns [`Credentials`] only when it created the
//! user, so a sync that covers a new table or onboards a project does not
//! invalidate any running reader.
//!
//! [`ensure_project`] is the explicit rotation: it generates a fresh 32-byte
//! password, applies it with `CREATE USER ... IDENTIFIED BY` for a missing
//! user or `ALTER USER ... IDENTIFIED BY` for an existing one, and returns it
//! once in [`Credentials`]. A failure before the credential is returned drops
//! a user this call created, so a retry provisions it freshly; an existing
//! user's password is never touched by that rollback.
//! [`rotate_password`] changes one existing user's password without the
//! policy work. The password is never stored in Postgres and never logged.
//! The binary's `bootstrap clickhouse-sync --rotate --project` is the
//! deliberate, per-project cutover; it prints that project's credentials
//! once for aether's secret store (spec §19 — this repository ships artifacts
//! only).
//!
//! # Tuning the caps
//!
//! The caps below are constants. Aether tunes them by changing them here (or
//! by applying its own `ALTER SETTINGS PROFILE` / `ALTER QUOTA` after
//! provisioning — ClickHouse keeps the last-applied definition); no config
//! file carries them because no consumer in this repository reads them.
//!
//! # Host bindings and dictionary grants
//!
//! Users are created without a `HOST` clause (any host) because the reader's
//! address is a deployment property aether owns; network policy in aether is
//! the restriction layer. Dictionary lookups bypass source-table row policies;
//! SELECT on a CLICKHOUSE dictionary's source can authorize lookups in 26.6.
//! The shared role therefore has no SELECT on `person_distinct_id`. Each user
//! gets SELECT and `dictGet` only on its own project-filtered dictionary, never
//! the global dictionary or another project's. No table-function source grants
//! (`remote`, `url`, `file`, `s3`, `postgresql`, ...) are made.
//!
//! # Project-reader credentials
//!
//! [`ReaderManifest`] loads the passwords aether stored after
//! `bootstrap clickhouse-sync`. [`ReaderFactory::mounted`] revalidates a
//! changed mounted file before the next project read; query execution builds
//! a per-project client from that manifest and never mints, rotates, or
//! falls back to the writer. See the module docs on [`readers`].
//!
//! # Restricted native read surfaces
//!
//! [`ensure_restricted`] provisions a second, closed credential per normalized
//! effective access restriction (spec §10, §11): row policies carry the typed
//! predicates, sanitizer columns remove hidden JSON keys, column grants and a
//! project-scoped view mask hidden physical columns, and everything else is
//! denied. [`RestrictedDescriptor`] is the nonsecret interface for the
//! operational bootstrap and the query compiler; see the module docs on
//! [`restricted`].

mod readers;
mod restricted;
pub use readers::{
    MANIFEST_VERSION, MAX_MANIFEST_BYTES, MAX_PASSWORD_BYTES, MAX_PROJECTS, MAX_RESTRICTED_ENTRIES,
    ReadCapability, ReaderFactory, ReaderManifest,
};
pub use restricted::{
    PROJECT_QUOTA_PREFIX, RESTRICTED_SCHEMA_REVISION, RestrictedDescriptor, RestrictedSources,
    SURFACE_PREFIX, deprovision_restricted, deprovision_restricted_descriptor, ensure_restricted,
    ensure_restricted_with_limits, project_quota_name, release_test_materializations,
    restricted_descriptor, restricted_restriction_digest, restricted_surface_name,
    rotate_restricted, rotate_restricted_password,
};

use base64::Engine as _;
use base64::prelude::BASE64_URL_SAFE_NO_PAD;
use clickhouse::Client;
use serde::Deserialize;
use turmeric_control::Project;

/// Settings profile shared by every per-project user.
pub const PROFILE: &str = "turmeric_ro";
/// Quota shared by every per-project user.
pub const QUOTA: &str = "turmeric_ro";
/// Role shared by every per-project user: explicit non-dictionary SELECT.
pub const ROLE: &str = "turmeric_ro";
/// The ClickHouse database every turmeric table lives in.
pub const DATABASE: &str = "turmeric";

/// `max_execution_time` (seconds) in the `turmeric_ro` profile.
pub const MAX_EXECUTION_TIME_SECS: u64 = 120;
/// `max_memory_usage` (bytes) in the `turmeric_ro` profile: 10 GiB.
pub const MAX_MEMORY_USAGE_BYTES: u64 = 10_000_000_000;
/// `max_bytes_before_external_group_by` (bytes) in the `turmeric_ro` profile:
/// 2 GB. An aggregation past it spills to disk instead of growing toward
/// `max_memory_usage`, so a query with many distinct group keys slows down
/// rather than spending the shared server's memory against other projects.
pub const MAX_BYTES_BEFORE_EXTERNAL_GROUP_BY: u64 = 2_000_000_000;
/// `max_bytes_before_external_sort` (bytes) in the `turmeric_ro` profile: 2 GB.
/// The window stages sort by session before they stream; past this they spill
/// to disk instead of growing toward `max_memory_usage`.
pub const MAX_BYTES_BEFORE_EXTERNAL_SORT: u64 = 2_000_000_000;
/// `max_rows_to_read` in the `turmeric_ro` profile.
pub const MAX_ROWS_TO_READ: u64 = 1_000_000_000;
/// `max_result_rows` in the `turmeric_ro` profile.
pub const MAX_RESULT_ROWS: u64 = 10_000_000;
/// Quota window: one hour, in seconds.
pub const QUOTA_INTERVAL_SECS: u64 = 3_600;
/// Maximum `read_rows` per quota interval.
pub const QUOTA_MAX_READ_ROWS: u64 = 10_000_000_000;
/// Maximum `read_bytes` per quota interval.
pub const QUOTA_MAX_READ_BYTES: u64 = 100_000_000_000;
/// Maximum `query_selects` per quota interval, for each project reader. The
/// quota is keyed by user name, so the counters are per project. Project reads
/// run as this user, so they are charged here: the live UI polls events every 2
/// seconds and counts every 10, about 2,160 selects per open dashboard per
/// hour. 100,000 admits roughly 46 such dashboards per project per hour.
pub const QUOTA_MAX_QUERY_SELECTS: u64 = 100_000;

/// A test-only profile/quota variant. Production provisioning always uses the
/// crate constants; the isolation suite uses a tiny quota to prove ClickHouse
/// actually trips it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Maximum `read_rows` per quota interval.
    pub quota_max_read_rows: u64,
    /// Maximum `read_bytes` per quota interval.
    pub quota_max_read_bytes: u64,
    /// Maximum `query_selects` per quota interval.
    pub quota_max_query_selects: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            quota_max_read_rows: QUOTA_MAX_READ_ROWS,
            quota_max_read_bytes: QUOTA_MAX_READ_BYTES,
            quota_max_query_selects: QUOTA_MAX_QUERY_SELECTS,
        }
    }
}

/// The credentials for one project's ClickHouse user, returned exactly once.
///
/// `password` is generated fresh by every call that (re)sets it. It is never
/// stored in Postgres and never logged; `Debug` redacts it.
pub struct Credentials {
    /// The ClickHouse user name: `turmeric_ro_<ch_project_id>`.
    pub user: String,
    /// The generated password. Shown once to the caller; never persisted here.
    pub password: String,
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credentials")
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .finish()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The ClickHouse server rejected a statement.
    #[error("clickhouse: {0}")]
    ClickHouse(#[from] clickhouse::error::Error),
    /// The project's `ch_project_id` cannot name a ClickHouse user/policy.
    #[error("invalid ch_project_id {0:?}: must match ^[a-z0-9_-]{{1,64}}$")]
    InvalidProjectId(String),
    /// A mounted project-reader credential is missing, oversized, or invalid.
    /// The message is fixed and never carries a password, user, or path.
    #[error("{0}")]
    Readers(String),
    /// The access context has no policy assignments. That is the deliberate
    /// unrestricted-within-project context, not an error fallback: the caller
    /// reads through the project reader and no restricted surface exists.
    #[error("effective access is unrestricted; use the project reader")]
    Unrestricted,
    /// A validated restriction did not render as SQL. The restriction was
    /// already accepted by policy validation, so this is a provisioner defect,
    /// never a silently weakened surface.
    #[error("restricted surface predicate: {0}")]
    Predicate(#[from] turmeric_query::InsightError),
    /// A restriction cannot be enforced natively and is refused rather than
    /// silently weakened.
    #[error("restricted surface restriction is not supported: {0}")]
    UnsupportedRestriction(String),
    /// A hard provisioned-surface limit would be exceeded. Refusing before DDL
    /// keeps one tenant from growing the shared table without bound.
    #[error("restricted surface capacity exhausted: {0}")]
    Capacity(String),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// The ClickHouse user name for a project: `turmeric_ro_<ch_project_id>`.
pub fn user_name(ch_project_id: &str) -> Result<String> {
    validate_ch_project_id(ch_project_id)?;
    Ok(format!("turmeric_ro_{ch_project_id}"))
}

/// The row-policy name for one project on one table.
fn policy_name(ch_project_id: &str) -> String {
    format!("turmeric_ro_{ch_project_id}")
}

/// `ch_project_id` uses [`turmeric_protocol::valid_project_id`]; re-checking
/// here means this crate never interpolates an unchecked value into DDL. The
/// value is still single-quoted/escaped where it appears as a string literal,
/// and backtick-quoted where it appears as an identifier.
fn validate_ch_project_id(value: &str) -> Result<()> {
    if turmeric_protocol::valid_project_id(value) {
        Ok(())
    } else {
        Err(Error::InvalidProjectId(value.to_owned()))
    }
}

/// Single-quotes a string literal for ClickHouse DDL, escaping the two
/// characters that can leave the literal.
fn literal(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// Backtick-quotes an identifier (database/table from `system.tables`, or a
/// name already restricted to `[a-z0-9_-]`).
fn ident(value: &str) -> String {
    format!("`{}`", value.replace('\\', "\\\\").replace('`', "\\`"))
}

/// The exact length of [`generate_password`]'s base64url encoding.
pub(crate) const GENERATED_PASSWORD_BYTES: usize = 43;

/// 32 random bytes (two v4 UUIDs, the same construction `turmeric-control`
/// uses for signing keys), base64url-encoded: 256 bits from a UUID's 122.
///
/// Bootstrap publishes this password before it installs it, so a failed
/// document write never retires a credential the mount still names.
pub fn generate_password() -> String {
    let mut bytes = [0u8; 32];
    bytes[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    bytes[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    let password = BASE64_URL_SAFE_NO_PAD.encode(bytes);
    debug_assert_eq!(password.len(), GENERATED_PASSWORD_BYTES);
    password
}

#[derive(clickhouse::Row, Deserialize)]
struct TableName {
    name: String,
}

/// Every base table in `turmeric.*`, sorted for deterministic DDL. Views and
/// materialized views are excluded: they hold no rows, and a policy on the
/// underlying table governs reads through them (a view's own policy would be
/// redundant; `Dictionary` engines are included — they are readable tables).
async fn turmeric_tables(admin: &Client) -> Result<Vec<String>> {
    let rows: Vec<TableName> = admin
        .query(
            "SELECT name FROM system.tables \
             WHERE database = ? AND engine NOT IN ('View', 'MaterializedView') \
             ORDER BY name",
        )
        .bind(DATABASE)
        .fetch_all()
        .await?;
    Ok(rows
        .into_iter()
        .map(|row| row.name)
        .filter(|name| {
            name.as_str() != restricted::HIDDEN_KEY_ROWS
                && name.as_str() != restricted::HIDDEN_KEY_DICTIONARY
        })
        .collect())
}

/// Ensures the shared read-only settings profile: readonly, bounded execution,
/// memory and row caps, overflow throws.
/// Idempotent: `IF NOT EXISTS` creates, then `ALTER` re-applies the exact
/// definition so drift is corrected.
pub(crate) async fn ensure_profile(admin: &Client) -> Result<()> {
    let profile_ddl = format!(
        "readonly = 1, \
         max_execution_time = {MAX_EXECUTION_TIME_SECS}, \
         max_memory_usage = {MAX_MEMORY_USAGE_BYTES}, \
         max_bytes_before_external_group_by = {MAX_BYTES_BEFORE_EXTERNAL_GROUP_BY}, \
         max_bytes_before_external_sort = {MAX_BYTES_BEFORE_EXTERNAL_SORT}, \
         max_rows_to_read = {MAX_ROWS_TO_READ}, \
         max_result_rows = {MAX_RESULT_ROWS}, \
         result_overflow_mode = 'throw'"
    );
    for statement in [
        format!("CREATE SETTINGS PROFILE IF NOT EXISTS {PROFILE} SETTINGS {profile_ddl}"),
        format!("ALTER SETTINGS PROFILE {PROFILE} SETTINGS {profile_ddl}"),
    ] {
        admin.query(&statement).execute().await?;
    }
    Ok(())
}

/// Ensures the shared profile, quota and role with production limits.
/// Idempotent: `IF NOT EXISTS` creates, then `ALTER` re-applies the exact
/// definition so drift (or a test variant) is corrected on the next call.
///
/// The quota is created without grantees: `TO CURRENT_USER` would throttle the
/// admin connection that runs ingestion, and `TO ALL` would throttle every
/// other cluster user. [`assign_quota`] binds it to the project users instead.
async fn ensure_shared(admin: &Client, limits: Limits) -> Result<()> {
    ensure_profile(admin).await?;
    // Keyed by user name: each project reader gets its own counters. ClickHouse's
    // default key is none, which charges every grantee against one shared budget,
    // so one project's reads would exhaust every other project's.
    let quota_limits = format!(
        "KEYED BY user_name FOR INTERVAL {QUOTA_INTERVAL_SECS} SECOND \
         MAX read_rows = {}, read_bytes = {}, query_selects = {}",
        limits.quota_max_read_rows, limits.quota_max_read_bytes, limits.quota_max_query_selects,
    );
    admin
        .query(&format!(
            "CREATE QUOTA IF NOT EXISTS {QUOTA} {quota_limits}"
        ))
        .execute()
        .await?;
    // Rewriting an unchanged quota restarts its interval, which drops the
    // counters a reader has already spent. A drift correction still applies.
    if !quota_matches(admin, QUOTA, &limits).await? {
        admin
            .query(&format!("ALTER QUOTA {QUOTA} {quota_limits}"))
            .execute()
            .await?;
    }
    admin
        .query(&format!("CREATE ROLE IF NOT EXISTS {ROLE}"))
        .execute()
        .await?;
    // A broad `SELECT ON turmeric.*` grant would also cover dictionary tables
    // and the identity source. Revoke it only when it exists: an unconditional
    // revoke briefly removes the per-table grants and can fail a reader query
    // that runs during a routine sync.
    let broad: u64 = admin
        .query(
            "SELECT count() FROM system.grants WHERE role_name = ? \
             AND access_type = 'SELECT' AND database = ? \
             AND (table IS NULL OR table = '') AND is_partial_revoke = 0",
        )
        .bind(ROLE)
        .bind(DATABASE)
        .fetch_one()
        .await?;
    if broad > 0 {
        admin
            .query(&format!("REVOKE SELECT ON {DATABASE}.* FROM {ROLE}"))
            .execute()
            .await?;
    }

    // `SELECT ON *.*` would reach every other database and `system.*`, which
    // spec §10 forbids (SELECT on `turmeric.*` only). Revoke it only when it
    // exists, for the same reason as the `turmeric.*` revoke above.
    let everything: u64 = admin
        .query(
            "SELECT count() FROM system.grants WHERE role_name = ? \
             AND access_type = 'SELECT' AND database IS NULL \
             AND table IS NULL AND is_partial_revoke = 0",
        )
        .bind(ROLE)
        .fetch_one()
        .await?;
    if everything > 0 {
        admin
            .query(&format!("REVOKE SELECT ON *.* FROM {ROLE}"))
            .execute()
            .await?;
    }
    // Source SELECT can authorize dictGet in ClickHouse 26.6, bypassing source
    // row policies. Only explicit grants on project-filtered dictionaries are
    // safe; deny both dictionary tables and their shared identity source.
    // Materialized views are excluded with dictionaries. A view's row policy
    // is the policy of the view name, not of its TO target, so SELECT on the
    // view would read the target without the tenant's project policy. The
    // target table keeps its own grant and policy. No reader query names an
    // `_mv`; the compiler and the fixed API statements use the targets.
    let tables = admin
        .query(
            "SELECT name FROM system.tables \
             WHERE database = ? AND engine NOT IN ('Dictionary', 'MaterializedView') \
             AND name != 'person_distinct_id' AND name != ?",
        )
        .bind(DATABASE)
        .bind(restricted::HIDDEN_KEY_ROWS)
        .fetch_all::<TableName>()
        .await?;
    for table in tables {
        admin
            .query(&format!(
                "GRANT SELECT ON {DATABASE}.{} TO {ROLE}",
                ident(&table.name)
            ))
            .execute()
            .await?;
    }
    admin
        .query(&format!(
            "REVOKE SELECT ON {DATABASE}.person_distinct_id FROM {ROLE}"
        ))
        .execute()
        .await?;
    // A grant issued before materialized views were excluded stays until it is
    // revoked. ClickHouse accepts a revoke of a privilege the role does not
    // hold, so this is safe on a database that never had the grant.
    let views = admin
        .query(
            "SELECT name FROM system.tables \
             WHERE database = ? AND engine = 'MaterializedView'",
        )
        .bind(DATABASE)
        .fetch_all::<TableName>()
        .await?;
    for view in views {
        admin
            .query(&format!(
                "REVOKE SELECT ON {DATABASE}.{} FROM {ROLE}",
                ident(&view.name)
            ))
            .execute()
            .await?;
    }
    // A legacy release kept the hidden-key registry in this tenant database.
    // Exclude and revoke it even though current provisioning uses the private
    // internal database, so an upgraded or partially migrated cluster cannot
    // expose other surfaces' key names through the shared role.
    admin
        .query(&format!(
            "REVOKE SELECT ON {DATABASE}.{} FROM {ROLE}",
            ident(restricted::HIDDEN_KEY_ROWS)
        ))
        .execute()
        .await?;
    admin
        .query(&format!(
            "REVOKE SELECT, dictGet ON {DATABASE}.{} FROM {ROLE}",
            ident(restricted::HIDDEN_KEY_DICTIONARY)
        ))
        .execute()
        .await?;
    // Source grants would let the role read outside `turmeric.*` through a
    // table function regardless of row policies. They are never granted; the
    // revokes make a hand-added grant visible as drift this call removes.
    // ClickHouse has no `REVOKE IF EXISTS`, and revoking an unheld privilege
    // succeeds, so the call is safe on every provision.
    for function in ["remote", "url", "file", "s3", "postgres", "mysql"] {
        admin
            .query(&format!("REVOKE {function} ON *.* FROM {ROLE}"))
            .execute()
            .await?;
    }
    Ok(())
}

/// Whether the stored quota already has this interval, these limits and the
/// per-user key. A missing quota does not match, so the caller creates it and
/// then rewrites. `system.quota_limits` stores the interval in seconds and one
/// nullable max per resource, so the comparison does not depend on how
/// ClickHouse prints the clause; `system.quotas.keys` carries the key list, which
/// is what separates per-reader counters from one shared bucket. (This version
/// has no `keyed_by` column.)
async fn quota_matches(admin: &Client, name: &str, limits: &Limits) -> Result<bool> {
    #[derive(clickhouse::Row, Deserialize)]
    struct Stored {
        interval_seconds: u32,
        max_read_rows: Option<u64>,
        max_read_bytes: Option<u64>,
        max_query_selects: Option<u64>,
    }
    #[derive(clickhouse::Row, Deserialize)]
    struct Keyed {
        keys: Vec<String>,
    }
    let stored: Option<Stored> = admin
        .query(
            "SELECT duration AS interval_seconds, max_read_rows, max_read_bytes, \
             max_query_selects FROM system.quota_limits WHERE quota_name = ?",
        )
        .bind(name)
        .fetch_optional()
        .await?;
    let keyed: Option<Keyed> = admin
        .query(
            "SELECT arrayMap(key -> toString(key), keys) AS keys \
             FROM system.quotas WHERE name = ?",
        )
        .bind(name)
        .fetch_optional()
        .await?;
    Ok(stored.is_some_and(|stored| {
        keyed.is_some_and(|keyed| keyed.keys == ["user_name"])
            && u64::from(stored.interval_seconds) == QUOTA_INTERVAL_SECS
            && stored.max_read_rows == Some(limits.quota_max_read_rows)
            && stored.max_read_bytes == Some(limits.quota_max_read_bytes)
            && stored.max_query_selects == Some(limits.quota_max_query_selects)
    }))
}

/// Binds the shared quota to exactly the project users that exist in
/// ClickHouse and do not have a per-project restricted quota. `ALTER QUOTA ...
/// TO` replaces the grantee list, so the call is idempotent, drops a
/// deprovisioned user from the quota, and keeps a project whose restricted
/// surfaces introduced a per-project bucket on that one bucket instead of two
/// independent allowances (spec §10). Bootstrap is one operator process
/// walking projects in order (spec §10), which is what makes the
/// read-modify-write of the list safe; a parallel bootstrap would need a lock
/// this crate cannot get from ClickHouse.
async fn assign_quota(admin: &Client) -> Result<()> {
    #[derive(clickhouse::Row, Deserialize)]
    struct UserName {
        name: String,
    }
    let users: Vec<UserName> = admin
        .query("SELECT name FROM system.users WHERE startsWith(name, ?) ORDER BY name")
        .bind(format!("{ROLE}_"))
        .fetch_all()
        .await?;
    // A per-project quota is named `turmeric_rq_<ch_project_id>`; the matching
    // project reader is `turmeric_ro_<ch_project_id>`. Those readers are
    // charged by their project bucket instead.
    let quotas: Vec<UserName> = admin
        .query("SELECT name FROM system.quotas WHERE startsWith(name, ?) ORDER BY name")
        .bind(crate::restricted::PROJECT_QUOTA_PREFIX)
        .fetch_all()
        .await?;
    let surfaced: std::collections::BTreeSet<String> = quotas
        .iter()
        .filter_map(|quota| {
            quota
                .name
                .strip_prefix(crate::restricted::PROJECT_QUOTA_PREFIX)
                .map(|project| format!("{ROLE}_{project}"))
        })
        .collect();
    let wanted: std::collections::BTreeSet<String> = users
        .iter()
        .filter(|user| !surfaced.contains(&user.name))
        .map(|user| user.name.clone())
        .collect();
    #[derive(clickhouse::Row, Deserialize)]
    struct QuotaState {
        apply_to_list: Vec<String>,
    }
    let current: std::collections::BTreeSet<String> = admin
        .query("SELECT apply_to_list FROM system.quotas WHERE name = ?")
        .bind(QUOTA)
        .fetch_optional::<QuotaState>()
        .await?
        .map(|quota| quota.apply_to_list.into_iter().collect())
        .unwrap_or_default();

    if current == wanted {
        return Ok(());
    }
    let grantees = if wanted.is_empty() {
        "NONE".to_string()
    } else {
        wanted
            .iter()
            .map(|user| ident(user))
            .collect::<Vec<_>>()
            .join(", ")
    };
    admin
        .query(&format!("ALTER QUOTA IF EXISTS {QUOTA} TO {grantees}"))
        .execute()
        .await?;
    Ok(())
}

/// The ClickHouse dictionary that resolves one project's distinct ids.
pub(crate) fn identity_dictionary_name(ch_project_id: &str) -> String {
    format!("person_identity_{ch_project_id}")
}

/// The shared project identity dictionary's `CREATE` statement. It is project
/// infrastructure: project provisioning and restricted-surface provisioning
/// both re-assert the same definition.
pub(crate) fn identity_dictionary_ddl(ch_project_id: &str) -> String {
    format!(
        "CREATE DICTIONARY IF NOT EXISTS {DATABASE}.{} \
         (distinct_id String, person_id String, project_id String) PRIMARY KEY distinct_id \
         SOURCE(CLICKHOUSE(QUERY {})) LIFETIME(MIN 1 MAX 5) LAYOUT(COMPLEX_KEY_HASHED())",
        ident(&identity_dictionary_name(ch_project_id)),
        literal(&format!(
            "SELECT distinct_id, person_id, project_id FROM {DATABASE}.person_distinct_id FINAL \
             WHERE project_id = {} AND expire_at > now()",
            literal(ch_project_id)
        ))
    )
}

/// Creates the per-project user if it is missing, and re-applies its row
/// policies, profile and quota.
///
/// An existing user keeps its current password: this is the routine
/// `clickhouse-sync` path, so onboarding a project or covering a new table
/// does not interrupt any running reader. Credentials are returned only when
/// the user was created now; `None` means the caller must keep the password it
/// already holds. Use [`ensure_project`] for an explicit rotation.
pub async fn ensure_project_once(admin: &Client, project: &Project) -> Result<Option<Credentials>> {
    ensure_project_impl(admin, project, Limits::default(), false, None).await
}

/// Creates (or re-applies) the per-project user and its row policies, with a
/// freshly generated password. See the crate docs for the password contract.
/// If provisioning fails after creating a missing user, that new user is
/// dropped so a retry gets a fresh, returned password; an existing user and
/// its password are never touched by the rollback.
pub async fn ensure_project(admin: &Client, project: &Project) -> Result<Credentials> {
    ensure_project_with_limits(admin, project, Limits::default()).await
}

/// [`ensure_project`] installing `password` instead of generating one.
///
/// `clickhouse-sync --manifest` publishes the password first and calls this
/// only after that write succeeds. The password is not printed again.
pub async fn ensure_project_password(
    admin: &Client,
    project: &Project,
    password: &str,
) -> Result<Credentials> {
    if password.is_empty() || password.len() > MAX_PASSWORD_BYTES {
        return Err(Error::Readers(
            "reader password is empty or longer than the limit".into(),
        ));
    }
    ensure_project_impl(
        admin,
        project,
        Limits::default(),
        true,
        Some(password.to_owned()),
    )
    .await?
    .ok_or_else(|| Error::Readers("project rotation produced no credential".into()))
}

/// [`ensure_project`] with explicit quota limits. Test-only in practice: the
/// isolation suite provisions a tiny quota and asserts ClickHouse trips it,
/// then re-provisions with the production limits.
pub async fn ensure_project_with_limits(
    admin: &Client,
    project: &Project,
    limits: Limits,
) -> Result<Credentials> {
    ensure_project_impl(admin, project, limits, true, None)
        .await
        .map(|credentials| credentials.expect("rotation always returns credentials"))
}

/// `rotate` unconditionally replaces the password; otherwise an existing user
/// keeps it and no credentials are returned. `password` overrides generation
/// when the caller already published one.
async fn ensure_project_impl(
    admin: &Client,
    project: &Project,
    limits: Limits,
    rotate: bool,
    password: Option<String>,
) -> Result<Option<Credentials>> {
    let user = user_name(&project.ch_project_id)?;
    let sql_user = ident(&user);
    let existing: u64 = admin
        .query("SELECT count() FROM system.users WHERE name = ?")
        .bind(&user)
        .fetch_one()
        .await?;
    let created = existing == 0;
    let password = if rotate || created {
        Some(password.unwrap_or_else(generate_password))
    } else {
        None
    };
    ensure_shared(admin, limits).await?;
    // A failure after CREATE USER would leave a user whose generated password
    // was never returned. Roll that user back so a routine retry provisions it
    // afresh; an existing user is never dropped.
    let provisioned = provision_project(
        admin,
        project,
        &sql_user,
        password.as_deref(),
        rotate,
        created,
    )
    .await;
    if let Err(error) = provisioned {
        if created {
            if let Err(cleanup) = admin
                .query(&format!("DROP USER IF EXISTS {sql_user}"))
                .execute()
                .await
            {
                tracing::warn!(
                    event = "chaccess.project.rollback_failed",
                    user = %user,
                    error = %cleanup,
                    "failed to roll back a partially created ClickHouse user"
                );
            } else if let Err(cleanup) = assign_quota(admin).await {
                tracing::warn!(
                    event = "chaccess.project.rollback_failed",
                    user = %user,
                    error = %cleanup,
                    "failed to remove a rolled-back ClickHouse user from the quota"
                );
            }
        }
        return Err(error);
    }
    tracing::info!(
        event = "chaccess.project.ensured",
        user = %user,
        ch_project_id = %project.ch_project_id,
        rotated = password.is_some(),
        "ensured ClickHouse read-only user"
    );
    Ok(password.map(|password| Credentials { user, password }))
}

async fn provision_project(
    admin: &Client,
    project: &Project,
    sql_user: &str,
    password: Option<&str>,
    rotate: bool,
    created: bool,
) -> Result<()> {
    // `IF NOT EXISTS` does not update an existing definition. A new user is
    // born with its password; an existing user's password is untouched here so
    // a rotation that fails below leaves the previous credential valid.
    let create = match password.filter(|_| created) {
        Some(password) => format!(
            "CREATE USER IF NOT EXISTS {sql_user} IDENTIFIED BY {} SETTINGS PROFILE {PROFILE}",
            literal(password)
        ),
        None => format!("CREATE USER IF NOT EXISTS {sql_user} SETTINGS PROFILE {PROFILE}"),
    };
    for statement in [
        create,
        format!("ALTER USER {sql_user} SETTINGS PROFILE {PROFILE}"),
    ] {
        admin.query(&statement).execute().await?;
    }
    assign_quota(admin).await?;
    // Dictionary lookups bypass row policies. Partial revokes on the shared
    // wildcard role deny every identity dictionary; only its owner gets SELECT.
    let dictionary = ident(&identity_dictionary_name(&project.ch_project_id));
    admin
        .query(&identity_dictionary_ddl(&project.ch_project_id))
        .execute()
        .await?;
    admin
        .query(&format!(
            "REVOKE SELECT, dictGet ON {DATABASE}.person_identity FROM {ROLE}"
        ))
        .execute()
        .await?;
    admin
        .query(&format!(
            "REVOKE SELECT, dictGet ON {DATABASE}.{dictionary} FROM {ROLE}"
        ))
        .execute()
        .await?;
    let policy = policy_name(&project.ch_project_id);
    for table in turmeric_tables(admin).await? {
        // Ensure the ClickHouse admin/writer user running materialized views on
        // INSERT retains unrestricted SELECT once row policies exist on a table.
        for bypass in [
            format!(
                "CREATE ROW POLICY IF NOT EXISTS turmeric_internal_writer ON {}.{} \
                 FOR SELECT USING 1 TO CURRENT_USER",
                ident(DATABASE),
                ident(&table),
            ),
            format!(
                "ALTER ROW POLICY turmeric_internal_writer ON {}.{} \
                 FOR SELECT USING 1 TO CURRENT_USER",
                ident(DATABASE),
                ident(&table),
            ),
        ] {
            admin.query(&bypass).execute().await?;
        }
        // The policy restricts SELECT only; writes are refused by the
        // `readonly` profile and by the absence of any write grant.
        for statement in [
            format!(
                "CREATE ROW POLICY IF NOT EXISTS {} ON {}.{} \
                 FOR SELECT USING project_id = {} TO {sql_user}",
                ident(&policy),
                ident(DATABASE),
                ident(&table),
                literal(&project.ch_project_id)
            ),
            format!(
                "ALTER ROW POLICY {} ON {}.{} \
                 FOR SELECT USING project_id = {} TO {sql_user}",
                ident(&policy),
                ident(DATABASE),
                ident(&table),
                literal(&project.ch_project_id)
            ),
        ] {
            admin.query(&statement).execute().await?;
        }
    }
    // Do not expose a newly created user until every policy is installed.
    admin
        .query(&format!("GRANT {ROLE} TO {sql_user}"))
        .execute()
        .await?;
    admin
        .query(&format!(
            "GRANT SELECT, dictGet ON {DATABASE}.{dictionary} TO {sql_user}"
        ))
        .execute()
        .await?;
    // A project that owns a restricted-surface quota keeps its reader on that
    // one bucket (spec §10): project provisioning joins it there instead of
    // creating a second allowance through the role quota. This runs before a
    // rotation so a failure leaves the previous password valid, and it is
    // covered by the created-user rollback.
    crate::restricted::assign_project_quota_if_present(admin, project).await?;
    if let Some(password) = password.filter(|_| rotate && !created) {
        admin
            .query(&format!(
                "ALTER USER {sql_user} IDENTIFIED BY {} SETTINGS PROFILE {PROFILE}",
                literal(password)
            ))
            .execute()
            .await?;
    }
    Ok(())
}

/// Generates and applies a new password for the project's user, returning it
/// once. Errors if the user does not exist (provision first).
pub async fn rotate_password(admin: &Client, project: &Project) -> Result<Credentials> {
    let user = user_name(&project.ch_project_id)?;
    let password = generate_password();
    admin
        .query(&format!(
            "ALTER USER {} IDENTIFIED BY {}",
            ident(&user),
            literal(&password)
        ))
        .execute()
        .await?;
    tracing::info!(
        event = "chaccess.project.rotated",
        user = %user,
        ch_project_id = %project.ch_project_id,
        "rotated ClickHouse read-only user password"
    );
    Ok(Credentials { user, password })
}

/// Drops the project's row policies (on every current `turmeric.*` table) and
/// its user. Idempotent: dropping twice succeeds.
pub async fn deprovision(admin: &Client, project: &Project) -> Result<()> {
    let user = user_name(&project.ch_project_id)?;
    let policy = policy_name(&project.ch_project_id);
    admin
        .query(&format!("DROP USER IF EXISTS {}", ident(&user)))
        .execute()
        .await?;
    for table in turmeric_tables(admin).await? {
        admin
            .query(&format!(
                "DROP POLICY IF EXISTS {} ON {}.{}",
                ident(&policy),
                ident(DATABASE),
                ident(&table)
            ))
            .execute()
            .await?;
    }
    admin
        .query(&format!(
            "DROP DICTIONARY IF EXISTS {DATABASE}.{}",
            ident(&identity_dictionary_name(&project.ch_project_id))
        ))
        .execute()
        .await?;
    // A dropped user otherwise stays named in the quota's grantee list, in the
    // shared role quota and in the project's restricted-surface quota.
    assign_quota(admin).await?;
    crate::restricted::assign_project_quota_if_present(admin, project).await?;
    tracing::info!(
        event = "chaccess.project.deprovisioned",
        user = %user,
        ch_project_id = %project.ch_project_id,
        "dropped ClickHouse read-only user"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn user_name_prefixes_a_valid_id() {
        assert_eq!(user_name("acme-web").unwrap(), "turmeric_ro_acme-web");
        assert_eq!(user_name("a").unwrap(), "turmeric_ro_a");
    }

    #[test]
    fn user_name_rejects_values_that_could_leave_the_identifier() {
        for bad in ["", "A", "a b", "a'b", "a;b", "a`b", "a.b", "a/b", "å"] {
            assert!(user_name(bad).is_err(), "{bad:?} must be rejected");
        }
        assert!(user_name(&"a".repeat(65)).is_err());
        assert!(user_name(&"a".repeat(64)).is_ok());
    }

    #[test]
    fn literals_and_idents_escape_their_terminators() {
        assert_eq!(literal("a'b\\c"), "'a\\'b\\\\c'");
        assert_eq!(ident("a`b"), "`a\\`b`");
    }

    #[test]
    fn passwords_are_32_bytes_and_unique() {
        let one = generate_password();
        let two = generate_password();
        assert_ne!(one, two);
        assert_eq!(
            BASE64_URL_SAFE_NO_PAD.decode(&one).unwrap().len(),
            32,
            "password must carry 32 bytes"
        );
    }

    #[test]
    fn credentials_debug_redacts_the_password() {
        let credentials = Credentials {
            user: "turmeric_ro_x".into(),
            password: "hunter2-secret".into(),
        };
        let rendered = format!("{credentials:?}");
        assert!(rendered.contains("turmeric_ro_x"), "{rendered}");
        assert!(!rendered.contains("hunter2-secret"), "{rendered}");
    }
}

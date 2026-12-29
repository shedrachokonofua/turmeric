//! Applies `migrations/*.sql` in version order. A version is recorded with
//! the SHA-256 of its file; an applied version whose file later changed is an
//! error, mirroring the ClickHouse migrator. A session-level
//! `pg_advisory_lock` serializes concurrent migrators from every role,
//! including the ClickHouse migrator, which takes the same lock through
//! `Control::lock_migrations`. `IF NOT EXISTS` keeps the migration record
//! table creation idempotent.

use std::time::Duration;

use sha2::{Digest, Sha256};
use sqlx::{Connection as _, PgConnection, PgPool, Row as _};

use crate::{Error, Result};

struct Migration {
    version: i64,
    name: &'static str,
    sql: &'static str,
}

const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "001_control.sql",
        sql: include_str!("../migrations/001_control.sql"),
    },
    Migration {
        version: 2,
        name: "002_identity.sql",
        sql: include_str!("../migrations/002_identity.sql"),
    },
    Migration {
        version: 3,
        name: "003_definitions.sql",
        sql: include_str!("../migrations/003_definitions.sql"),
    },
    Migration {
        version: 4,
        name: "004_project_timezone.sql",
        sql: include_str!("../migrations/004_project_timezone.sql"),
    },
    Migration {
        version: 5,
        name: "005_query_jobs.sql",
        sql: include_str!("../migrations/005_query_jobs.sql"),
    },
    Migration {
        version: 6,
        name: "006_orphan_fence.sql",
        sql: include_str!("../migrations/006_orphan_fence.sql"),
    },
    Migration {
        version: 7,
        name: "007_query_scopes.sql",
        sql: include_str!("../migrations/007_query_scopes.sql"),
    },
    Migration {
        version: 8,
        name: "008_access_policies.sql",
        sql: include_str!("../migrations/008_access_policies.sql"),
    },
    Migration {
        version: 9,
        name: "009_erasures.sql",
        sql: include_str!("../migrations/009_erasures.sql"),
    },
    Migration {
        version: 10,
        name: "010_erasure_scope.sql",
        sql: include_str!("../migrations/010_erasure_scope.sql"),
    },
    Migration {
        version: 11,
        name: "011_iac.sql",
        sql: include_str!("../migrations/011_iac.sql"),
    },
    Migration {
        version: 12,
        name: "012_validate_iac.sql",
        sql: include_str!("../migrations/012_validate_iac.sql"),
    },
    Migration {
        version: 13,
        name: "013_member_identity.sql",
        sql: include_str!("../migrations/013_member_identity.sql"),
    },
    Migration {
        version: 14,
        name: "014_test_account_filters.sql",
        sql: include_str!("../migrations/014_test_account_filters.sql"),
    },
    Migration {
        version: 15,
        name: "015_sql_scope.sql",
        sql: include_str!("../migrations/015_sql_scope.sql"),
    },
    Migration {
        version: 16,
        name: "016_data_marks.sql",
        sql: include_str!("../migrations/016_data_marks.sql"),
    },
    Migration {
        version: 17,
        name: "017_exploration_and_ai.sql",
        sql: include_str!("../migrations/017_exploration_and_ai.sql"),
    },
    Migration {
        version: 18,
        name: "018_evidence.sql",
        sql: include_str!("../migrations/018_evidence.sql"),
    },
    Migration {
        version: 19,
        name: "019_investigator.sql",
        sql: include_str!("../migrations/019_investigator.sql"),
    },
    Migration {
        version: 20,
        name: "020_workload_actor_type.sql",
        sql: include_str!("../migrations/020_workload_actor_type.sql"),
    },
];

// Any constant is fine; this one is arbitrary but fixed. The ClickHouse
// migrator takes the same lock. It is a session-level lock: a transaction
// lock is released when its backend dies, while a session lock stays held
// until the connection is gone, so a migrator whose connection was severed
// cannot keep running DDL after another migrator has acquired it.
const MIGRATION_LOCK: i64 = 0x7463_6f6e_7472_6f6c;

/// Attempts one migration gets when its fail-fast lock acquisition loses to a
/// live transaction. Every failed attempt is rolled back before the next, so
/// no lock is ever held across the backoff. `011_iac.sql` takes its lock set
/// with `NOWAIT`; a database with a long-running conflicting transaction fails
/// the job instead of queueing reads behind exclusive requests.
const LOCK_ATTEMPTS: u32 = 20;
/// Pause between lock attempts, after the failed transaction has rolled back.
const LOCK_RETRY_DELAY: Duration = Duration::from_millis(100);

const SCHEMA_MIGRATIONS_DDL: &str = "CREATE TABLE IF NOT EXISTS schema_migrations (
    version bigint PRIMARY KEY,
    name text NOT NULL,
    checksum text NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now()
)";

/// The advisory lock held by every schema migrator.
///
/// The lock is session-scoped on a connection detached from the pool, so a
/// severed backend cannot be checked out by the next locker before this holder
/// notices. `ensure` checks that this backend still owns the lock, which fails
/// once the backend is gone and Postgres has released it. Dropping the guard
/// closes the connection, which releases the lock.
pub struct MigrationLock {
    connection: Option<sqlx::PgConnection>,
    backend: i32,
}

impl MigrationLock {
    fn connection(&mut self) -> Result<&mut sqlx::PgConnection> {
        self.connection.as_mut().ok_or(Error::Unavailable)
    }

    /// Fails when this connection no longer holds the migration lock. Call it
    /// between statements of a migration that runs on another server, so a
    /// severed backend stops the migrator before another one proceeds.
    pub async fn ensure(&mut self) -> Result<()> {
        let backend = self.backend;
        let connection = self.connection()?;
        // `pg_advisory_lock_held` only accepts a 32-bit key, so ownership of
        // the 64-bit key is read from the lock table for this backend. The
        // halves are masked, not cast: the high half does not fit in a signed
        // 32-bit integer.
        let classid = i32::from_ne_bytes(((MIGRATION_LOCK as u64 >> 32) as u32).to_ne_bytes());
        let objid = i32::from_ne_bytes((MIGRATION_LOCK as u32).to_ne_bytes());
        let held: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                SELECT 1 FROM pg_locks
                WHERE locktype = 'advisory'
                  AND pid = $1
                  AND classid = $2
                  AND objid = $3
                  AND objsubid = 1
                  AND granted
            )",
        )
        .bind(backend)
        .bind(classid)
        .bind(objid)
        .fetch_one(&mut *connection)
        .await?;
        if !held {
            // The backend is gone. Dropping the detached connection cannot
            // return it to the pool.
            self.connection = None;
            return Err(Error::Unavailable);
        }
        Ok(())
    }

    /// Releases the lock and closes the connection.
    pub async fn unlock(mut self) -> Result<()> {
        let Some(mut connection) = self.connection.take() else {
            return Ok(());
        };
        sqlx::query("SELECT pg_advisory_unlock($1)")
            .bind(MIGRATION_LOCK)
            .execute(&mut connection)
            .await?;
        Ok(())
    }
}

pub(super) async fn lock(pool: &PgPool) -> Result<MigrationLock> {
    let pooled = pool.acquire().await?;
    // Detach before taking the lock, so this connection can never return to
    // the pool while it holds it. `detach` consumes the pooled handle.
    let mut connection = pooled.detach();
    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(MIGRATION_LOCK)
        .execute(&mut connection)
        .await?;
    let backend: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut connection)
        .await?;
    Ok(MigrationLock {
        connection: Some(connection),
        backend,
    })
}

pub(super) async fn migrate_schema(pool: &PgPool) -> Result<()> {
    let mut lock = lock(pool).await?;
    {
        let connection = lock.connection()?;
        sqlx::query(SCHEMA_MIGRATIONS_DDL)
            .execute(&mut *connection)
            .await?;
        let rows = sqlx::query("SELECT version, checksum FROM schema_migrations ORDER BY version")
            .fetch_all(&mut *connection)
            .await?;
        let applied: Vec<(i64, String)> = rows
            .into_iter()
            .map(|row| (row.get("version"), row.get("checksum")))
            .collect();
        verify_checksums(&applied, MIGRATIONS)?;
        for migration in MIGRATIONS {
            if applied
                .iter()
                .any(|(version, _)| *version == migration.version)
            {
                continue;
            }
            apply_migration(connection, migration).await?;
        }
    }
    lock.unlock().await?;
    Ok(())
}

/// Applies one migration in its own transaction and records it. A migration
/// that takes its locks fail-fast reports SQLSTATE 55P03; that attempt is
/// rolled back before the bounded retry, so no exclusive lock is held across
/// the backoff and no migration is recorded for a failed attempt. Anything else
/// is returned at once.
async fn apply_migration(connection: &mut PgConnection, migration: &Migration) -> Result<()> {
    let mut attempt = 1;
    loop {
        // One transaction per migration: locks a migration takes are released
        // when it commits, so a later validation or backfill cannot hold an
        // earlier migration's ACCESS EXCLUSIVE lock open behind it.
        let mut transaction = connection.begin().await?;
        let applied = sqlx::raw_sql(migration.sql)
            .execute(&mut *transaction)
            .await;
        match applied {
            Ok(_) => {
                sqlx::query(
                    "INSERT INTO schema_migrations (version, name, checksum) VALUES ($1, $2, $3)",
                )
                .bind(migration.version)
                .bind(migration.name)
                .bind(checksum(migration.sql))
                .execute(&mut *transaction)
                .await?;
                transaction.commit().await?;
                tracing::info!(
                    event = "control.migration.applied",
                    version = migration.version,
                    name = migration.name,
                    "applied control-plane migration"
                );
                return Ok(());
            }
            Err(error) if lock_not_available(&error) && attempt < LOCK_ATTEMPTS => {
                // Release every lock this attempt took before the backoff; a
                // retry must start from a transaction that holds nothing.
                transaction.rollback().await?;
                tracing::debug!(
                    event = "control.migration.lock_retry",
                    version = migration.version,
                    attempt,
                    "control migration lost its lock attempt; retrying after rollback"
                );
                tokio::time::sleep(LOCK_RETRY_DELAY).await;
                attempt += 1;
            }
            Err(error) => {
                transaction.rollback().await?;
                if lock_not_available(&error) {
                    tracing::warn!(
                        event = "control.migration.lock_exhausted",
                        version = migration.version,
                        attempt,
                        "control migration could not acquire its lock set after every attempt"
                    );
                }
                return Err(error.into());
            }
        }
    }
}

/// Whether `error` is PostgreSQL's `lock_not_available`: a fail-fast lock
/// acquisition, or `lock_timeout`, lost to a conflicting transaction.
fn lock_not_available(error: &sqlx::Error) -> bool {
    matches!(
        error,
        sqlx::Error::Database(database) if database.code().as_deref() == Some("55P03")
    )
}

fn verify_checksums(applied: &[(i64, String)], migrations: &[Migration]) -> Result<()> {
    for migration in migrations {
        if let Some((_, recorded)) = applied
            .iter()
            .find(|(version, _)| *version == migration.version)
        {
            let current = checksum(migration.sql);
            if recorded != &current {
                return Err(Error::Invalid(format!(
                    "{} was applied with checksum {recorded} but its file now has {current}",
                    migration.name
                )));
            }
        }
    }
    Ok(())
}

pub(crate) fn checksum(sql: &str) -> String {
    Sha256::digest(sql.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    fn migration(version: i64, sql: &'static str) -> Migration {
        Migration {
            version,
            name: "test.sql",
            sql,
        }
    }

    #[test]
    fn checksum_matches_the_sha256_of_the_bytes() {
        assert_eq!(
            checksum("abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn an_applied_version_whose_file_changed_is_an_error() {
        let migrations = [migration(1, "CREATE A;\n")];
        let applied = [(1, checksum("CREATE B;\n"))];
        let error = verify_checksums(&applied, &migrations).expect_err("checksum mismatch");
        assert!(
            error.to_string().contains("was applied with checksum"),
            "{error}"
        );
    }

    #[test]
    fn matching_and_unapplied_versions_are_accepted() {
        let migrations = [migration(1, "CREATE A;\n"), migration(2, "CREATE B;\n")];
        let applied = [(1, checksum("CREATE A;\n"))];
        verify_checksums(&applied, &migrations).expect("unchanged and new");
    }

    /// A fresh database on the configured server, or `None` when services are
    /// not configured. The upgrade test starts from recorded versions 1-8, as a
    /// deployment over an existing control plane does.
    async fn fresh_database() -> Option<(String, PgPool)> {
        let base = match std::env::var("TURMERIC_DATABASE_URL") {
            Ok(url) => url,
            Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
                panic!("TURMERIC_DATABASE_URL must be set when TURMERIC_REQUIRE_SERVICES=1")
            }
            Err(_) => {
                eprintln!("skipping migration lock test: TURMERIC_DATABASE_URL is not set");
                return None;
            }
        };
        let name = format!("tic_lock_{}", uuid::Uuid::new_v4().simple());
        let mut admin = PgConnection::connect(&base)
            .await
            .expect("connect to Postgres");
        sqlx::query(&format!("CREATE DATABASE {name}"))
            .execute(&mut admin)
            .await
            .expect("create the test database");
        admin.close().await.ok();
        let mut url = url::Url::parse(&base).expect("TURMERIC_DATABASE_URL is a URL");
        url.set_path(&name);
        let url = url.to_string();
        let pool = PgPool::connect(&url)
            .await
            .expect("connect to the test database");
        Some((url, pool))
    }

    /// Records the migrations up to `last` the way `migrate_schema` does, so the
    /// next call applies only the versions after it.
    async fn apply_recorded(pool: &PgPool, last: i64) {
        sqlx::query(SCHEMA_MIGRATIONS_DDL)
            .execute(pool)
            .await
            .expect("create the migration record table");
        for migration in MIGRATIONS
            .iter()
            .filter(|migration| migration.version <= last)
        {
            sqlx::raw_sql(migration.sql)
                .execute(pool)
                .await
                .unwrap_or_else(|error| panic!("apply {}: {error}", migration.name));
            sqlx::query(
                "INSERT INTO schema_migrations (version, name, checksum) VALUES ($1, $2, $3)",
            )
            .bind(migration.version)
            .bind(migration.name)
            .bind(checksum(migration.sql))
            .execute(pool)
            .await
            .expect("record the applied migration");
        }
    }

    /// The performance blocker's claim, pinned against real Postgres: a live
    /// transaction that holds an ordinary read lock on `projects` must not turn
    /// the upgrade into a multi-second read stall. The migration fails its lock
    /// attempt at once, retries a bounded number of times with nothing held, and
    /// completes once the conflict is released.
    #[tokio::test]
    async fn a_held_lock_fails_the_upgrade_fast_and_never_queues_reads() {
        let Some((url, pool)) = fresh_database().await else {
            return;
        };
        apply_recorded(&pool, 8).await;

        // An ordinary reader's transaction, as an old replica serving traffic.
        let mut holder = PgConnection::connect(&url)
            .await
            .expect("connect the lock holder");
        sqlx::query("BEGIN")
            .execute(&mut holder)
            .await
            .expect("begin the holder transaction");
        sqlx::query("LOCK TABLE projects IN ACCESS SHARE MODE")
            .execute(&mut holder)
            .await
            .expect("hold a read lock on the project table");

        // Reads must keep answering while the upgrade retries its lock set.
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        let reading = Arc::new(AtomicBool::new(true));
        let reader_flag = reading.clone();
        let reader_url = url.clone();
        let reads = tokio::spawn(async move {
            let mut reader = PgConnection::connect(&reader_url)
                .await
                .expect("connect the reader");
            let mut worst = Duration::ZERO;
            let mut samples = 0u32;
            while reader_flag.load(Ordering::Relaxed) {
                let started = std::time::Instant::now();
                let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM projects")
                    .fetch_one(&mut reader)
                    .await
                    .expect("a project read while the upgrade retries");
                assert_eq!(rows, 0);
                worst = worst.max(started.elapsed());
                samples += 1;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            (worst, samples)
        });

        let started = std::time::Instant::now();
        let error = migrate_schema(&pool)
            .await
            .expect_err("a held read lock must fail the upgrade");
        let elapsed = started.elapsed();
        reading.store(false, Ordering::Relaxed);
        let (worst, samples) = reads.await.expect("join the reader task");
        assert!(samples > 1, "the read loop sampled the upgrade window");
        assert!(
            error.to_string().contains("lock"),
            "the failure names the lock, not a queued statement: {error}"
        );
        assert!(
            elapsed < Duration::from_secs(10),
            "the upgrade must not wait out the blocker: {elapsed:?}"
        );
        assert!(
            worst < Duration::from_secs(1),
            "a failed attempt must not queue project reads; worst {worst:?}"
        );

        sqlx::query("ROLLBACK")
            .execute(&mut holder)
            .await
            .expect("release the held lock");
        migrate_schema(&pool)
            .await
            .expect("the upgrade completes once the lock is released");
        let versions: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM schema_migrations ORDER BY version")
                .fetch_all(&pool)
                .await
                .expect("read the recorded versions");
        assert_eq!(versions, (1..=MIGRATIONS.len() as i64).collect::<Vec<_>>());
        let versioned: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM information_schema.columns
             WHERE table_name = 'projects' AND column_name = 'version'",
        )
        .fetch_one(&pool)
        .await
        .expect("read the project columns");
        assert_eq!(versioned, 1, "the upgrade added the project version");
    }
    /// Migration 013 keeps a removed member's identity distinct: the re-added
    /// subject is a new row (so historical bindings stay inert), an old
    /// replica's role update moves the version, and the token guard refuses a
    /// token for a removed member. Also pins 012's tombstone exclusion.
    #[tokio::test]
    async fn member_identity_migration_keeps_revived_subjects_distinct() {
        let Some((_, pool)) = fresh_database().await else {
            return;
        };
        apply_recorded(&pool, 11).await;
        let org = Uuid::new_v4();
        let project = Uuid::new_v4();
        sqlx::query("INSERT INTO orgs (id, slug, name) VALUES ($1, 'migration', 'Migration')")
            .bind(org)
            .execute(&pool)
            .await
            .expect("insert the org");
        sqlx::query(
            "INSERT INTO projects (id, org_id, slug, name, ch_project_id)
             VALUES ($1, $2, 'migration', 'Migration', 'migration')",
        )
        .bind(project)
        .bind(org)
        .execute(&pool)
        .await
        .expect("insert the project");
        // A deleted definition whose name parses as a UUID: 012 must ignore it.
        sqlx::query(
            "INSERT INTO definitions
                 (id, project_id, kind, name, definition, version, updated_at, deleted)
             VALUES ($1, $2, 'virtual-events', '00000000-0000-4000-8000-000000000001',
                     '{}'::jsonb, 1, now(), true)",
        )
        .bind(Uuid::new_v4())
        .bind(project)
        .execute(&pool)
        .await
        .expect("insert the deleted definition");
        let live = Uuid::new_v4();
        let gone = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO members (id, org_id, user_id, email, role) VALUES
                 ($1, $3, 'live@example.test', 'live@example.test', 'member'),
                 ($2, $3, 'gone@example.test', 'gone@example.test', 'member')",
        )
        .bind(live)
        .bind(gone)
        .bind(org)
        .execute(&pool)
        .await
        .expect("insert the members");
        sqlx::query("UPDATE members SET deleted_at = now() WHERE id = $1")
            .bind(gone)
            .execute(&pool)
            .await
            .expect("tombstone the member");

        migrate_schema(&pool)
            .await
            .expect("012 ignores a deleted tombstone and 013 applies");
        let latest: i64 = sqlx::query_scalar("SELECT max(version) FROM schema_migrations")
            .fetch_one(&pool)
            .await
            .expect("read the last migration");
        assert_eq!(latest, MIGRATIONS.len() as i64);

        // An old replica's role change carries no version; the trigger moves it.
        sqlx::query("UPDATE members SET role = 'admin' WHERE id = $1")
            .bind(live)
            .execute(&pool)
            .await
            .expect("change the role without a version");
        let version: i64 = sqlx::query_scalar("SELECT version FROM members WHERE id = $1")
            .bind(live)
            .fetch_one(&pool)
            .await
            .expect("read the bumped version");
        assert_eq!(version, 2);

        // A token for the removed member is refused even though its row exists.
        let refused = sqlx::query(
            "INSERT INTO api_tokens
                 (id, prefix, token_hash, org_id, member_id, scopes, min_role)
             VALUES ($1, 'removed1', decode(repeat('01', 32), 'hex'), $2, $3, '{}', 'viewer')",
        )
        .bind(Uuid::new_v4())
        .bind(org)
        .bind(gone)
        .execute(&pool)
        .await
        .expect_err("a removed member cannot get a token");
        assert!(
            refused.to_string().contains("removed member"),
            "unexpected guard error: {refused}"
        );

        // Re-adding the subject creates a new identity; the tombstone keeps the
        // old one, so a binding made to it cannot resolve through the newcomer.
        let again = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO members (id, org_id, user_id, email, role)
             VALUES ($1, $2, 'gone@example.test', 'gone@example.test', 'member')",
        )
        .bind(again)
        .bind(org)
        .execute(&pool)
        .await
        .expect("re-add the subject as a new row");
        assert_ne!(again, gone);
        let old_still_tombstoned: bool =
            sqlx::query_scalar("SELECT deleted_at IS NOT NULL FROM members WHERE id = $1")
                .bind(gone)
                .fetch_one(&pool)
                .await
                .expect("read the tombstone");
        assert!(old_still_tombstoned);

        // Two live rows still share no subject.
        let duplicate = sqlx::query(
            "INSERT INTO members (id, org_id, user_id, email, role)
             VALUES ($1, $2, 'live@example.test', 'live@example.test', 'member')",
        )
        .bind(Uuid::new_v4())
        .bind(org)
        .execute(&pool)
        .await;
        assert!(duplicate.is_err(), "a live duplicate must be refused");
    }
}

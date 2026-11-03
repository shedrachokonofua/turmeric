//! Applies `migrations/*.sql` in version order. A version is recorded with
//! the SHA-256 of its file; an applied version whose file later changed is an
//! error, mirroring the ClickHouse migrator. A session-level
//! `pg_advisory_lock` serializes concurrent migrators from every role,
//! including the ClickHouse migrator, which takes the same lock through
//! `Control::lock_migrations`. `IF NOT EXISTS` keeps the migration record
//! table creation idempotent.

use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Row as _};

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
];

// Any constant is fine; this one is arbitrary but fixed. The ClickHouse
// migrator takes the same lock. It is a session-level lock: a transaction
// lock is released when its backend dies, while a session lock stays held
// until the connection is gone, so a migrator whose connection was severed
// cannot keep running DDL after another migrator has acquired it.
const MIGRATION_LOCK: i64 = 0x7463_6f6e_7472_6f6c;

const SCHEMA_MIGRATIONS_DDL: &str = "CREATE TABLE IF NOT EXISTS schema_migrations (
    version bigint PRIMARY KEY,
    name text NOT NULL,
    checksum text NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now()
)";

/// The advisory lock held by every schema migrator.
///
/// The lock is session-scoped on a dedicated connection. `ensure` checks that
/// this connection still owns it, which fails once the backend is gone and
/// Postgres has released the lock to the next waiter. Dropping the guard
/// releases the lock.
pub struct MigrationLock {
    connection: sqlx::pool::PoolConnection<Postgres>,
}

impl MigrationLock {
    /// Fails when this connection no longer holds the migration lock. Call it
    /// between statements of a migration that runs outside this transaction,
    /// so a severed backend stops the migrator before another one proceeds.
    pub async fn ensure(&mut self) -> Result<()> {
        let held: bool = sqlx::query_scalar("SELECT pg_advisory_lock_held($1)")
            .bind(MIGRATION_LOCK)
            .fetch_one(&mut *self.connection)
            .await?;
        if !held {
            return Err(Error::Unavailable);
        }
        Ok(())
    }

    /// Releases the lock and returns the connection to the pool.
    pub async fn unlock(mut self) -> Result<()> {
        sqlx::query("SELECT pg_advisory_unlock($1)")
            .bind(MIGRATION_LOCK)
            .execute(&mut *self.connection)
            .await?;
        Ok(())
    }
}

pub(super) async fn lock(pool: &PgPool) -> Result<MigrationLock> {
    let mut connection = pool.acquire().await?;
    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(MIGRATION_LOCK)
        .execute(&mut *connection)
        .await?;
    Ok(MigrationLock { connection })
}

pub(super) async fn migrate_schema(pool: &PgPool) -> Result<()> {
    let mut lock = lock(pool).await?;
    sqlx::query(SCHEMA_MIGRATIONS_DDL)
        .execute(&mut *lock.connection)
        .await?;
    let rows = sqlx::query("SELECT version, checksum FROM schema_migrations ORDER BY version")
        .fetch_all(&mut *lock.connection)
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
        sqlx::raw_sql(migration.sql)
            .execute(&mut *lock.connection)
            .await?;
        sqlx::query("INSERT INTO schema_migrations (version, name, checksum) VALUES ($1, $2, $3)")
            .bind(migration.version)
            .bind(migration.name)
            .bind(checksum(migration.sql))
            .execute(&mut *lock.connection)
            .await?;
        tracing::info!(
            event = "control.migration.applied",
            version = migration.version,
            name = migration.name,
            "applied control-plane migration"
        );
    }
    lock.unlock().await?;
    Ok(())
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

fn checksum(sql: &str) -> String {
    Sha256::digest(sql.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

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
}

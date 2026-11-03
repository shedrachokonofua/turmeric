//! Applies `migrations/*.sql` in version order. A version is recorded with
//! the SHA-256 of its file; an applied version whose file later changed is an
//! error, mirroring the ClickHouse migrator. `pg_advisory_xact_lock` serializes
//! concurrent migrators from every role, including the ClickHouse migrator,
//! which takes the same lock through `Control::lock_migrations`. `IF NOT EXISTS`
//! keeps the migration record table creation idempotent.

use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Row as _, Transaction};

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
// migrator takes the same lock.
const MIGRATION_LOCK: i64 = 0x7463_6f6e_7472_6f6c;

const SCHEMA_MIGRATIONS_DDL: &str = "CREATE TABLE IF NOT EXISTS schema_migrations (
    version bigint PRIMARY KEY,
    name text NOT NULL,
    checksum text NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now()
)";

/// The advisory lock held by every schema migrator. Dropping the transaction
/// without committing releases it; call sites that run other DDL under it
/// commit explicitly.
pub struct MigrationLock<'a> {
    transaction: Transaction<'a, Postgres>,
}

impl<'a> MigrationLock<'a> {
    pub(super) fn transaction(&mut self) -> &mut Transaction<'a, Postgres> {
        &mut self.transaction
    }

    /// Releases the lock after the guarded migration succeeded.
    pub async fn commit(self) -> Result<()> {
        self.transaction.commit().await?;
        Ok(())
    }

    /// Releases the lock without committing; the lock transaction has no
    /// writes, so this only returns the connection.
    pub async fn rollback(self) -> Result<()> {
        self.transaction.rollback().await?;
        Ok(())
    }
}

pub(super) async fn lock(pool: &PgPool) -> Result<MigrationLock<'_>> {
    let mut transaction = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(MIGRATION_LOCK)
        .execute(&mut *transaction)
        .await?;
    Ok(MigrationLock { transaction })
}

pub(super) async fn migrate_schema(pool: &PgPool) -> Result<()> {
    let mut lock = lock(pool).await?;
    {
        let transaction = lock.transaction();
        sqlx::query(SCHEMA_MIGRATIONS_DDL)
            .execute(&mut **transaction)
            .await?;
        let rows = sqlx::query("SELECT version, checksum FROM schema_migrations ORDER BY version")
            .fetch_all(&mut **transaction)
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
                .execute(&mut **transaction)
                .await?;
            sqlx::query(
                "INSERT INTO schema_migrations (version, name, checksum) VALUES ($1, $2, $3)",
            )
            .bind(migration.version)
            .bind(migration.name)
            .bind(checksum(migration.sql))
            .execute(&mut **transaction)
            .await?;
            tracing::info!(
                event = "control.migration.applied",
                version = migration.version,
                name = migration.name,
                "applied control-plane migration"
            );
        }
    }
    lock.commit().await?;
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

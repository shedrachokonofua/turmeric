//! Applies `schema/*.sql` in version order. Each applied version is recorded
//! with the checksum of its file, and a recorded version whose file has since
//! changed is an error: an edited migration would otherwise diverge silently
//! from the database it claims to describe.

use anyhow::{Context as _, Result, ensure};
use clickhouse::Client;
use sha2::{Digest, Sha256};
use turmeric_control::Control;

struct Migration {
    version: u32,
    name: &'static str,
    sql: &'static str,
}

const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "001_initial.sql",
        sql: include_str!("../../../schema/001_initial.sql"),
    },
    Migration {
        version: 2,
        name: "002_capture.sql",
        sql: include_str!("../../../schema/002_capture.sql"),
    },
    Migration {
        version: 3,
        name: "003_error_count.sql",
        sql: include_str!("../../../schema/003_error_count.sql"),
    },
    Migration {
        version: 4,
        name: "004_frustration.sql",
        sql: include_str!("../../../schema/004_frustration.sql"),
    },
    Migration {
        version: 5,
        name: "005_pageview_count.sql",
        sql: include_str!("../../../schema/005_pageview_count.sql"),
    },
    Migration {
        version: 6,
        name: "006_definitions.sql",
        sql: include_str!("../../../schema/006_definitions.sql"),
    },
    Migration {
        version: 7,
        name: "007_usage.sql",
        sql: include_str!("../../../schema/007_usage.sql"),
    },
    Migration {
        version: 8,
        name: "008_ingestion_warnings.sql",
        sql: include_str!("../../../schema/008_ingestion_warnings.sql"),
    },
    Migration {
        version: 9,
        name: "009_usage_evidence.sql",
        sql: include_str!("../../../schema/009_usage_evidence.sql"),
    },
    Migration {
        version: 10,
        name: "010_identity.sql",
        sql: include_str!("../../../schema/010_identity.sql"),
    },
    Migration {
        version: 11,
        name: "011_lookup_definition.sql",
        sql: include_str!("../../../schema/011_lookup_definition.sql"),
    },
];

const SCHEMA_MIGRATIONS_DDL: &str = "CREATE TABLE IF NOT EXISTS turmeric.schema_migrations (version UInt32, name String, checksum String, applied_at DateTime DEFAULT now()) ENGINE = ReplacingMergeTree ORDER BY version";

#[derive(clickhouse::Row, serde::Deserialize)]
struct Applied {
    version: u32,
    checksum: String,
}

#[derive(clickhouse::Row, serde::Serialize)]
struct Record {
    version: u32,
    name: String,
    checksum: String,
}

/// Applies every migration not yet recorded, in version order, while holding
/// the same Postgres advisory lock as `Control::migrate`, so concurrent
/// migrators cannot interleave schema changes. Safe to run again and from
/// several callers at once; a recorded version whose file changed is an error.
///
/// The lock is session-scoped. Ownership is rechecked before every ClickHouse
/// statement and before each migration is recorded: a backend that dies
/// releases the lock, and the next statement then fails instead of continuing
/// after another migrator has taken it.
///
/// A migration with version > 10 must not contain `DROP VIEW` or `DROP TABLE`:
/// change a `TO`-table materialized view with
/// `ALTER TABLE turmeric.<mv> MODIFY QUERY ...`, which keeps writers live.
/// `migrations_after_010_do_not_drop_views` enforces the rule.
pub async fn migrate(client: &Client, control: &Control) -> Result<()> {
    let mut lock = control
        .lock_migrations()
        .await
        .context("acquiring the schema migration lock")?;
    match apply(client, &mut lock).await {
        Ok(()) => {
            lock.unlock()
                .await
                .context("releasing the schema migration lock")?;
            Ok(())
        }
        Err(error) => {
            if let Err(release) = lock.unlock().await {
                tracing::warn!(
                    error = %format!("{release:#}"),
                    "releasing the schema migration lock failed"
                );
            }
            Err(error)
        }
    }
}

async fn apply(client: &Client, lock: &mut turmeric_control::MigrationLock) -> Result<()> {
    lock.ensure()
        .await
        .context("confirming the schema migration lock")?;
    client
        .query("CREATE DATABASE IF NOT EXISTS turmeric")
        .execute()
        .await
        .context("creating database turmeric")?;
    lock.ensure()
        .await
        .context("confirming the schema migration lock")?;
    client
        .query(SCHEMA_MIGRATIONS_DDL)
        .execute()
        .await
        .context("creating turmeric.schema_migrations")?;
    lock.ensure()
        .await
        .context("confirming the schema migration lock")?;
    let applied: Vec<Applied> = client
        .query("SELECT version, checksum FROM turmeric.schema_migrations FINAL")
        .fetch_all()
        .await
        .context("reading applied migrations")?;
    for migration in MIGRATIONS {
        let checksum = checksum(migration.sql);
        if let Some(row) = applied.iter().find(|row| row.version == migration.version) {
            ensure!(
                row.checksum == checksum,
                "{} was applied with checksum {} but its file now has {checksum}",
                migration.name,
                row.checksum
            );
            continue;
        }
        for statement in statements(migration.sql) {
            lock.ensure()
                .await
                .context("confirming the schema migration lock")?;
            client
                .query(statement)
                .execute()
                .await
                .with_context(|| format!("applying {}: {statement}", migration.name))?;
        }
        lock.ensure()
            .await
            .context("confirming the schema migration lock")?;
        let record = Record {
            version: migration.version,
            name: migration.name.to_owned(),
            checksum,
        };
        let mut insert = client
            .insert_unescaped::<Record>("turmeric.schema_migrations")
            .await?;
        insert.write(&record).await?;
        insert.end().await?;
    }
    Ok(())
}

/// Each statement in a migration file ends with `;` at the end of its line, so
/// splitting on `;` followed by a newline yields one statement per entry.
fn statements(sql: &str) -> impl Iterator<Item = &str> {
    sql.split(";\n")
        .map(str::trim)
        .filter(|statement| !statement.is_empty())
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

    #[test]
    fn statements_split_on_semicolons_that_end_a_line() {
        let parts: Vec<&str> = statements("CREATE A;\n\nCREATE B (x Int);\n").collect();
        assert_eq!(parts, ["CREATE A", "CREATE B (x Int)"]);
    }

    #[test]
    fn a_semicolon_inside_a_line_does_not_split_a_statement() {
        let parts: Vec<&str> = statements("SELECT 'a;b' AS x;\n").collect();
        assert_eq!(parts, ["SELECT 'a;b' AS x"]);
    }

    #[test]
    fn checksum_matches_the_sha256_of_the_bytes() {
        assert_eq!(
            checksum("abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn checksum_changes_when_the_file_changes() {
        assert_ne!(checksum("CREATE A;"), checksum("CREATE A ;"));
    }

    /// SQL with `--` comments removed and runs of whitespace collapsed, so the
    /// guard below sees statements rather than comment prose or line wrapping.
    fn normalized(sql: &str) -> String {
        sql.lines()
            .map(|line| line.split_once("--").map_or(line, |(code, _)| code))
            .collect::<Vec<_>>()
            .join("\n")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_ascii_uppercase()
    }

    #[test]
    fn migrations_after_010_do_not_drop_views() {
        let mut checked = 0;
        for migration in MIGRATIONS.iter().filter(|migration| migration.version > 10) {
            checked += 1;
            let sql = normalized(migration.sql);
            assert!(
                !sql.contains("DROP VIEW"),
                "{} contains DROP VIEW; change a TO-table view with \
                 ALTER TABLE ... MODIFY QUERY instead",
                migration.name
            );
            assert!(
                !sql.contains("DROP TABLE"),
                "{} contains DROP TABLE; migrations after 010 must not drop \
                 tables under live writers",
                migration.name
            );
        }
        assert!(checked > 0, "expected at least one migration after 010");
    }
}

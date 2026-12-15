//! Applies `schema/*.sql` in version order. Each applied version is recorded
//! with the checksum of its file, and a recorded version whose file has since
//! changed is an error: an edited migration would otherwise diverge silently
//! from the database it claims to describe.

use std::time::Duration;

use anyhow::{Context as _, Result, bail, ensure};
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
    Migration {
        version: 12,
        name: "012_event_properties.sql",
        sql: include_str!("../../../schema/012_event_properties.sql"),
    },
    Migration {
        version: 13,
        name: "013_replay_distinct.sql",
        sql: include_str!("../../../schema/013_replay_distinct.sql"),
    },
    Migration {
        version: 14,
        name: "014_interaction.sql",
        sql: include_str!("../../../schema/014_interaction.sql"),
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
/// after another migrator has taken it. Every statement sent to ClickHouse is
/// also idempotent and convergent (see `effective_statements`), and every
/// request carries a ClickHouse query id that the migrator kills if ownership
/// is lost mid-request, so a delayed statement cannot undo a migration another
/// migrator completes.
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
    let run = uuid::Uuid::new_v4().simple().to_string();
    let mut sequence = 0u32;
    lock.ensure()
        .await
        .context("confirming the schema migration lock")?;
    execute_statement(
        client,
        lock,
        &run,
        &mut sequence,
        "CREATE DATABASE IF NOT EXISTS turmeric",
    )
    .await
    .context("creating database turmeric")?;
    lock.ensure()
        .await
        .context("confirming the schema migration lock")?;
    execute_statement(client, lock, &run, &mut sequence, SCHEMA_MIGRATIONS_DDL)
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
        for statement in effective_statements(migration)? {
            execute_statement(client, lock, &run, &mut sequence, &statement)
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

/// Runs one ClickHouse statement under the migration lock. The statement has
/// its own query id, so when the lock is lost the migrator can kill a request
/// that is already at the server instead of only refusing the next one.
async fn execute_statement(
    client: &Client,
    lock: &mut turmeric_control::MigrationLock,
    run: &str,
    sequence: &mut u32,
    statement: &str,
) -> Result<()> {
    *sequence += 1;
    let query_id = format!("turmeric-migrate-{run}-{sequence}");
    let query = client
        .query(statement)
        .with_setting("query_id", query_id.clone());
    let future = query.execute();
    tokio::pin!(future);
    let mut heartbeat = tokio::time::interval(Duration::from_millis(100));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            result = &mut future => return result.context("executing migration statement"),
            _ = heartbeat.tick() => {
                if let Err(error) = lock.ensure().await {
                    // A request sent before the lock was lost may still be
                    // running. Kill its query id and keep killing it for a
                    // short grace period in case the request is in flight.
                    for _ in 0..20 {
                        let kill = format!("KILL QUERY WHERE query_id = '{query_id}' SYNC");
                        let _ = tokio::time::timeout(
                            Duration::from_secs(1),
                            client.query(&kill).execute(),
                        )
                        .await;
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    return Err(error).context("confirming the schema migration lock");
                }
            }
        }
    }
}

/// Each statement in a migration file ends with `;` at the end of its line, so
/// splitting on `;` followed by a newline yields one statement per entry.
fn statements(sql: &str) -> impl Iterator<Item = &str> {
    sql.split(";\n")
        .map(str::trim)
        .filter(|statement| !statement.is_empty())
}

/// SQL with line and block comments removed. Quoted strings are preserved, so
/// a literal `--` or `/*` is not mistaken for a comment.
fn strip_comments(sql: &str) -> String {
    let mut code = String::with_capacity(sql.len());
    let mut characters = sql.chars().peekable();
    let mut quote: Option<char> = None;
    while let Some(character) = characters.next() {
        if let Some(delimiter) = quote {
            code.push(character);
            if character == '\\' {
                if let Some(escaped) = characters.next() {
                    code.push(escaped);
                }
            } else if character == delimiter {
                quote = None;
            }
            continue;
        }
        match character {
            '\'' | '"' | '`' => {
                quote = Some(character);
                code.push(character);
            }
            '-' if characters.peek() == Some(&'-') => {
                characters.next();
                for character in characters.by_ref() {
                    if character == '\n' {
                        code.push('\n');
                        break;
                    }
                }
            }
            '/' if characters.peek() == Some(&'*') => {
                characters.next();
                let mut previous = '\0';
                for character in characters.by_ref() {
                    if previous == '*' && character == '/' {
                        break;
                    }
                    previous = character;
                }
                code.push(' ');
            }
            _ => code.push(character),
        }
    }
    code
}

/// Statements sent to ClickHouse for a migration. Legacy migrations replace a
/// materialized view with `DROP VIEW` + `CREATE MATERIALIZED VIEW`. Replaying
/// those under concurrent migrators can leave a view missing if a request
/// outlives its advisory lock. They are rewritten to `CREATE ... IF NOT
/// EXISTS` plus `ALTER TABLE ... MODIFY QUERY`, both idempotent and
/// convergent, so a repeated or delayed statement cannot undo another
/// migrator's work. Any other destructive statement is rejected.
fn effective_statements(migration: &Migration) -> Result<Vec<String>> {
    let raw: Vec<String> = statements(migration.sql)
        .map(strip_comments)
        .map(|statement| statement.trim().to_owned())
        .filter(|statement| !statement.is_empty())
        .collect();
    let replaced: Vec<&str> = raw
        .iter()
        .filter_map(|statement| dropped_view(statement))
        .collect();
    let mut effective = Vec::with_capacity(raw.len());
    for statement in &raw {
        if dropped_view(statement).is_some() {
            continue;
        }
        if let Some(name) = created_view(statement) {
            effective.push(statement.clone());
            if replaced.contains(&name) {
                let select = view_select(statement).with_context(|| {
                    format!(
                        "{} replaces view {name} without a TO-table query",
                        migration.name
                    )
                })?;
                effective.push(format!("ALTER TABLE {name} MODIFY QUERY {select}"));
            }
            continue;
        }
        if statement
            .trim_start()
            .to_ascii_uppercase()
            .starts_with("DROP ")
        {
            bail!(
                "{} contains a destructive statement that is not a view replacement: {statement}",
                migration.name
            );
        }
        effective.push(statement.clone());
    }
    for name in replaced {
        ensure!(
            raw.iter()
                .any(|statement| created_view(statement) == Some(name)),
            "{} drops view {name} without recreating it",
            migration.name
        );
    }
    Ok(effective)
}

/// The view name in `DROP VIEW [IF EXISTS] [db.]name`, ending at whitespace,
/// a semicolon or the end of the statement.
fn dropped_view(statement: &str) -> Option<&str> {
    let trimmed = statement.trim();
    let upper = trimmed.to_ascii_uppercase();
    let mut rest = upper.strip_prefix("DROP VIEW ")?;
    rest = rest.trim_start();
    if let Some(after) = rest.strip_prefix("IF EXISTS ") {
        rest = after;
    }
    let offset = trimmed.len().checked_sub(rest.len())?;
    let end = trimmed[offset..]
        .find(|character: char| character.is_whitespace() || character == ';')
        .map_or(trimmed.len(), |index| offset + index);
    Some(&trimmed[offset..end])
}

/// The view name in `CREATE MATERIALIZED VIEW [IF NOT EXISTS] [db.]name`.
fn created_view(statement: &str) -> Option<&str> {
    let trimmed = statement.trim();
    let upper = trimmed.to_ascii_uppercase();
    let mut rest = upper.strip_prefix("CREATE MATERIALIZED VIEW ")?;
    rest = rest.trim_start();
    if let Some(after) = rest.strip_prefix("IF NOT EXISTS ") {
        rest = after;
    }
    let offset = trimmed.len().checked_sub(rest.len())?;
    let end = trimmed[offset..]
        .find(|character: char| character.is_whitespace() || character == '(')
        .map_or(trimmed.len(), |index| offset + index);
    Some(&trimmed[offset..end])
}

/// The `SELECT` after a materialized view's `TO <table> AS` clause.
fn view_select(statement: &str) -> Option<&str> {
    let upper = statement.to_ascii_uppercase();
    let after_to = upper.find(" TO ")? + 4;
    let as_offset = upper[after_to..].find(" AS")?;
    let after_as = after_to + as_offset + 3;
    let select = upper[after_as..].trim_start();
    let start = statement.len().checked_sub(select.len())?;
    Some(statement[start..].trim())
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

    /// SQL with comments removed and whitespace collapsed, so the guard sees
    /// statements rather than comment prose, comments between keywords or line
    /// wrapping.
    fn normalized(sql: &str) -> String {
        strip_comments(sql)
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_ascii_uppercase()
    }

    #[test]
    fn normalized_removes_comments_between_keywords() {
        assert_eq!(normalized("DROP /* obsolete */ VIEW x"), "DROP VIEW X");
        assert_eq!(normalized("DROP -- obsolete\nVIEW x"), "DROP VIEW X");
        assert_eq!(
            normalized("SELECT '-- not a comment' AS x"),
            "SELECT '-- NOT A COMMENT' AS X"
        );
    }

    #[test]
    fn no_applied_migration_sends_a_destructive_statement() {
        for migration in MIGRATIONS {
            for statement in effective_statements(migration).expect("effective statements") {
                let sql = normalized(&statement);
                assert!(
                    !sql.starts_with("DROP "),
                    "{} sends a destructive statement: {statement}",
                    migration.name
                );
            }
        }
    }

    #[test]
    fn legacy_view_replacements_become_create_and_alter() {
        let migration = MIGRATIONS
            .iter()
            .find(|migration| migration.version == 9)
            .expect("migration 009");
        let statements = effective_statements(migration).expect("effective statements");
        assert!(
            statements
                .iter()
                .all(|statement| !normalized(statement).contains("DROP VIEW"))
        );
        assert!(statements.iter().any(|statement| {
            normalized(statement).starts_with("ALTER TABLE TURMERIC.USAGE_EVENTS_MV MODIFY QUERY")
        }));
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

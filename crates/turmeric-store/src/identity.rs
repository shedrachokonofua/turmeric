//! Read-time identity. Writes require a cross-process project lock, not dictionary
//! reads: dictionaries are eventually refreshed and cannot enforce merge guards.
use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, TimeDelta, Timelike, Utc};
use clickhouse::Client;
use serde::{Deserialize, Serialize};
use turmeric_protocol::ingested::IngestedBatch;
use turmeric_telemetry::Metrics;

/// Maximum anonymous aliases, excluding the person's self mapping.
pub const MAX_ALIASES: u64 = 100;

fn placeholder(id: &str) -> bool {
    let id = id.trim();
    id.is_empty()
        || ["null", "undefined", "0", "guest"]
            .iter()
            .any(|bad| id.eq_ignore_ascii_case(bad))
}

#[derive(clickhouse::Row, Deserialize)]
struct Mapping {
    distinct_id: String,
    person_id: String,
    #[serde(with = "clickhouse::serde::chrono::datetime")]
    expire_at: DateTime<Utc>,
}

#[derive(clickhouse::Row, Serialize)]
struct Row<'a> {
    project_id: &'a str,
    distinct_id: &'a str,
    person_id: &'a str,
    version: u64,
    #[serde(with = "clickhouse::serde::chrono::datetime")]
    expire_at: DateTime<Utc>,
}

/// One `(anon, person)` mapping an event asks for, in event order. Repeated
/// asks stay separate so an already-expired one cannot mask or pre-empt a
/// later live attempt at the same pair.
struct Pair<'a> {
    anon: &'a str,
    person: &'a str,
    ts: DateTime<Utc>,
}

/// A distinct ID's row as this batch sees it: a `FINAL` row it read, or one it
/// has accepted earlier in the same batch.
#[derive(Clone, Copy)]
struct Current<'a> {
    person_id: &'a str,
    expire_at: DateTime<Utc>,
}

fn expiry(ts: DateTime<Utc>, retention: TimeDelta) -> Result<DateTime<Utc>> {
    let expiry = ts
        .checked_add_signed(retention)
        .context("identity expiry out of range")?;
    // `person_distinct_id.expire_at` is a second-precision DateTime. Compare
    // and write the same precision the column stores, or every redelivery of
    // an event with fractional seconds looks like it needs a fresh insert.
    expiry
        .with_nanosecond(0)
        .context("identity expiry out of range")
}

pub(crate) async fn process(
    client: &Client,
    pool: &sqlx::PgPool,
    batch: &IngestedBatch,
    token: &str,
    retention_days: u32,
    metrics: &Metrics,
) -> Result<()> {
    let retention = TimeDelta::try_days(i64::from(retention_days))
        .context("project.retention_days is out of range")?;
    // Walk every attempt in event order: one lock, one FINAL read and one
    // insert per message. Repeated attempts collapse only when the in-memory
    // mapping already satisfies the later attempt.
    let mut pairs: Vec<Pair<'_>> = Vec::new();
    for event in &batch.events {
        if event
            .properties
            .get("$process_person_profile")
            .and_then(serde_json::Value::as_bool)
            == Some(false)
        {
            continue;
        }
        if batch.token_user.is_none() && event.event != "$identify" {
            continue;
        }
        let person = event.distinct_id.as_str();
        let edge_anon = batch.token_user.as_ref().and_then(|_| {
            event
                .properties
                .get("$edge_anon_distinct_id")
                .and_then(serde_json::Value::as_str)
        });
        let sdk_anon = (event.event == "$identify")
            .then(|| {
                event
                    .properties
                    .get("$anon_distinct_id")
                    .and_then(serde_json::Value::as_str)
            })
            .flatten();
        // Establish the identified ID even without an alias or when an alias is rejected.
        // SDK and edge aliases can both be present and must be guarded independently.
        for anon in std::iter::once(person)
            .chain(edge_anon)
            .chain(sdk_anon.filter(|id| Some(*id) != edge_anon))
        {
            if placeholder(anon) || placeholder(person) {
                metrics.record_identity_rejected("placeholder");
                continue;
            }
            pairs.push(Pair {
                anon,
                person,
                ts: event.ts,
            });
        }
    }
    if pairs.is_empty() {
        return Ok(());
    }

    let mut ids: Vec<&str> = Vec::with_capacity(pairs.len() * 2);
    for pair in &pairs {
        for id in [pair.anon, pair.person] {
            if !ids.contains(&id) {
                ids.push(id);
            }
        }
    }
    let placeholders = vec!["?"; ids.len()].join(", ");

    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 127))")
        .bind(&batch.project_id)
        .execute(&mut *tx)
        .await?;
    // Fresh FINAL reads under the lock include every prior committed insert,
    // including redelivery after a crash between ClickHouse and Postgres. One
    // scan covers every candidate ID and every alias of every person.
    let mut query = client
        .query(&format!(
            "SELECT distinct_id, person_id, expire_at FROM turmeric.person_distinct_id FINAL \
             WHERE project_id = ? AND expire_at > now() \
             AND (distinct_id IN ({placeholders}) OR person_id IN ({placeholders}))"
        ))
        .bind(&batch.project_id);
    for id in &ids {
        query = query.bind(*id);
    }
    for id in &ids {
        query = query.bind(*id);
    }
    let mappings = query.fetch_all::<Mapping>().await?;
    let mut current: HashMap<&str, Current<'_>> = HashMap::with_capacity(mappings.len());
    for mapping in &mappings {
        current.insert(
            &mapping.distinct_id,
            Current {
                person_id: &mapping.person_id,
                expire_at: mapping.expire_at,
            },
        );
    }

    // Distinct IDs mapped by this batch, in key order. One row per ID: a later
    // attempt can extend the same self mapping, but never adds a second row for
    // it to an insert whose rows all share one version.
    let mut writes: BTreeMap<&str, (&str, DateTime<Utc>)> = BTreeMap::new();
    // Guards see the mappings accepted earlier in this batch only while they
    // are unexpired, exactly as the previous per-event FINAL read would have
    // seen them. An attempt whose own expiry is already past is still written
    // (as before) but stays invisible to the rest of the batch.
    let now = Utc::now();
    for pair in &pairs {
        let existing = current
            .get(pair.anon)
            .copied()
            .filter(|row| row.expire_at > now);
        // An unchanged mapping with enough life left needs no rewrite.
        if let Some(existing) = existing
            && existing.person_id == pair.person
            && existing.expire_at >= expiry(pair.ts, retention)?
        {
            continue;
        }
        let target = current
            .get(pair.person)
            .copied()
            .filter(|row| row.expire_at > now);
        let reason = if (pair.anon != pair.person
            && existing.is_some_and(|row| row.person_id == pair.anon))
            || target.is_some_and(|row| row.person_id != pair.person)
        {
            Some("already_person")
        } else if existing.is_some_and(|row| row.person_id != pair.person) {
            Some("already_aliased")
        } else if pair.anon != pair.person
            && existing.is_none()
            && current
                .iter()
                .filter(|(id, row)| {
                    row.expire_at > now && row.person_id == pair.person && **id != pair.person
                })
                .count() as u64
                >= MAX_ALIASES
        {
            Some("merge_cap")
        } else {
            None
        };
        if let Some(reason) = reason {
            metrics.record_identity_rejected(reason);
            continue;
        }
        let expire_at = expiry(pair.ts, retention)?;
        let live = expire_at > now;
        if pair.anon != pair.person {
            writes.insert(pair.anon, (pair.person, expire_at));
            if live {
                current.insert(
                    pair.anon,
                    Current {
                        person_id: pair.person,
                        expire_at,
                    },
                );
            }
        }
        let self_needed = !matches!(
            current
                .get(pair.person)
                .copied()
                .filter(|row| row.expire_at > now),
            Some(row) if row.person_id == pair.person && row.expire_at >= expire_at
        );
        if self_needed {
            writes.insert(pair.person, (pair.person, expire_at));
            if live {
                current.insert(
                    pair.person,
                    Current {
                        person_id: pair.person,
                        expire_at,
                    },
                );
            }
        }
    }

    if !writes.is_empty() {
        let version = u64::try_from(Utc::now().timestamp_micros())?;
        let mut insert = client
            .insert_unescaped::<Row<'_>>("turmeric.person_distinct_id")
            .await?
            .with_setting("insert_deduplication_token", format!("{token}:identity"))
            .with_setting("async_insert", "0");
        for (distinct_id, (person_id, expire_at)) in writes {
            insert
                .write(&Row {
                    project_id: &batch.project_id,
                    distinct_id,
                    person_id,
                    version,
                    expire_at,
                })
                .await?;
        }
        insert.end().await?;
    }

    tx.commit().await?;
    Ok(())
}

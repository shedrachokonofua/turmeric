//! Read-time identity. Writes require a cross-process project lock, not dictionary
//! reads: dictionaries are eventually refreshed and cannot enforce merge guards.
use std::collections::{BTreeMap, HashMap, HashSet};

use anyhow::{Context as _, Result};
use chrono::{DateTime, TimeDelta, Timelike, Utc};
use clickhouse::Client;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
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
    version: u64,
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

/// A row is visible only while its stored expiry is in the future. Check it at
/// each attempt: a row can expire while the batch's chunks are being read.
fn visible(row: Current<'_>, now: DateTime<Utc>) -> Option<Current<'_>> {
    (row.expire_at > now).then_some(row)
}

/// A person's aliases that are still live at `now`.
fn live_aliases(
    aliases: &HashMap<&str, HashMap<&str, DateTime<Utc>>>,
    person: &str,
    now: DateTime<Utc>,
) -> u64 {
    aliases.get(person).map_or(0, |by_id| {
        by_id.values().filter(|expiry| **expiry > now).count() as u64
    })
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

/// ClickHouse `hex(SHA256(id))`, uppercase. The FINAL read binds hashes
/// instead of raw IDs so a valid batch with long IDs cannot exceed
/// ClickHouse's query-size limit.
fn identity_hash(id: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut hash = String::with_capacity(64);
    for byte in Sha256::digest(id.as_bytes()) {
        hash.push(char::from(HEX[usize::from(byte >> 4)]));
        hash.push(char::from(HEX[usize::from(byte & 15)]));
    }
    hash
}

/// Hashes per FINAL read. Two IN lists of 512 hashes add about 68 KiB of
/// literals, well below ClickHouse's default 256 KiB `max_query_size`.
const HASHES_PER_QUERY: usize = 512;

async fn read_mappings(client: &Client, project: &str, hashes: &[String]) -> Result<Vec<Mapping>> {
    let placeholders = vec!["?"; hashes.len()].join(", ");
    let mut query = client
        .query(&format!(
            "SELECT distinct_id, person_id, version, expire_at FROM turmeric.person_distinct_id FINAL \
             WHERE project_id = ? AND expire_at > now() \
             AND (hex(SHA256(distinct_id)) IN ({placeholders}) OR hex(SHA256(person_id)) IN ({placeholders}))"
        ))
        .bind(project);
    for hash in hashes {
        query = query.bind(hash.as_str());
    }
    for hash in hashes {
        query = query.bind(hash.as_str());
    }
    Ok(query.fetch_all::<Mapping>().await?)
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
    // Walk every attempt in event order: one lock, chunked FINAL reads and
    // one insert per message. Repeated attempts collapse only when the
    // in-memory mapping already satisfies the later attempt.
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
    let mut seen: HashSet<&str> = HashSet::with_capacity(pairs.len() * 2);
    for pair in &pairs {
        for id in [pair.anon, pair.person] {
            if seen.insert(id) {
                ids.push(id);
            }
        }
    }
    let hashes: Vec<String> = ids.iter().map(|id| identity_hash(id)).collect();

    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 127))")
        .bind(&batch.project_id)
        .execute(&mut *tx)
        .await?;
    // Fresh FINAL reads under the lock include every prior committed insert,
    // including redelivery after a crash between ClickHouse and Postgres. A row
    // matched by both IN lists or by two chunks is harmless: the state map is
    // keyed by distinct ID.
    let mut mappings = Vec::new();
    for chunk in hashes.chunks(HASHES_PER_QUERY) {
        mappings.extend(read_mappings(client, &batch.project_id, chunk).await?);
    }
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
    // Live aliases by person, so the cap check scans one person's aliases
    // instead of the batch's whole mapping map.
    let mut aliases: HashMap<&str, HashMap<&str, DateTime<Utc>>> = HashMap::new();
    for (id, row) in &current {
        if *id != row.person_id {
            aliases
                .entry(row.person_id)
                .or_default()
                .insert(*id, row.expire_at);
        }
    }
    // Guards see the mappings accepted earlier in this batch only while they
    // are unexpired; an accepted attempt whose own expiry is already past is
    // not written, because it can never be visible.
    for pair in &pairs {
        let now = Utc::now();
        let existing = current
            .get(pair.anon)
            .copied()
            .and_then(|row| visible(row, now));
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
            .and_then(|row| visible(row, now));
        let reason = if (pair.anon != pair.person
            && existing.is_some_and(|row| row.person_id == pair.anon))
            || target.is_some_and(|row| row.person_id != pair.person)
        {
            Some("already_person")
        } else if existing.is_some_and(|row| row.person_id != pair.person) {
            Some("already_aliased")
        } else if pair.anon != pair.person
            && existing.is_none()
            && live_aliases(&aliases, pair.person, now) >= MAX_ALIASES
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
        // A mapping whose expiry is already past is invisible; writing it
        // would make a redelivery insert the same dead row again.
        if expire_at <= now {
            continue;
        }
        if pair.anon != pair.person {
            writes.insert(pair.anon, (pair.person, expire_at));
            current.insert(
                pair.anon,
                Current {
                    person_id: pair.person,
                    expire_at,
                },
            );
            aliases
                .entry(pair.person)
                .or_default()
                .insert(pair.anon, expire_at);
        }
        let self_needed = !matches!(
            current
                .get(pair.person)
                .copied()
                .and_then(|row| visible(row, now)),
            Some(row) if row.person_id == pair.person && row.expire_at >= expire_at
        );
        if self_needed {
            writes.insert(pair.person, (pair.person, expire_at));
            current.insert(
                pair.person,
                Current {
                    person_id: pair.person,
                    expire_at,
                },
            );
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
/// Distinct ids linked to `seeds` in one project, from `person_distinct_id`
/// FINAL. Never the dictionary: it refreshes late and would miss a mapping the
/// writer has already committed, or keep one erasure has already expired.
///
/// The closure of a seed is every live row whose distinct id or person id is a
/// seed, then every live alias of those people. A seed with no live row is
/// returned as itself, so events stored under an unresolved id are still
/// deleted.
pub async fn linked_distinct_ids(
    client: &Client,
    project: &str,
    seeds: &[String],
) -> Result<Vec<String>> {
    let mut people: HashSet<String> = HashSet::new();
    let mut ids: HashSet<String> = seeds.iter().cloned().collect();
    let hashes: Vec<String> = seeds.iter().map(|id| identity_hash(id)).collect();
    for chunk in hashes.chunks(HASHES_PER_QUERY) {
        for mapping in read_mappings(client, project, chunk).await? {
            if mapping.expire_at <= Utc::now() {
                continue;
            }
            people.insert(mapping.person_id.clone());
            ids.insert(mapping.distinct_id);
        }
    }
    if !people.is_empty() {
        let person_hashes: Vec<String> = people.iter().map(|id| identity_hash(id)).collect();
        for chunk in person_hashes.chunks(HASHES_PER_QUERY) {
            for mapping in read_person_aliases(client, project, chunk).await? {
                if mapping.expire_at > Utc::now() {
                    ids.insert(mapping.distinct_id);
                }
            }
        }
    }
    let mut out: Vec<String> = ids.into_iter().collect();
    out.sort();
    Ok(out)
}

/// The cross-process project lock the identity writer takes. Hold it across
/// the FINAL read and the expiring insert so a concurrent `$identify` cannot
/// commit a live row erasure has not seen.
pub async fn lock_project(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    project: &str,
) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 127))")
        .bind(project)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// Expires every live mapping of `distinct_ids` by inserting a newer row with
/// `expire_at` at the column's second precision of now. ReplacingMergeTree
/// keeps the highest version, and both the writer and the dictionary source
/// exclude `expire_at <= now()`, so the link cannot be resurrected by a merge
/// of the older row. Returns how many rows were expired. Empty input writes
/// nothing.
pub async fn erase_mappings(
    client: &Client,
    project: &str,
    distinct_ids: &[String],
) -> Result<u32> {
    if distinct_ids.is_empty() {
        return Ok(0);
    }
    let hashes: Vec<String> = distinct_ids.iter().map(|id| identity_hash(id)).collect();
    let mut live = Vec::new();
    for chunk in hashes.chunks(HASHES_PER_QUERY) {
        for mapping in read_exact(client, project, chunk).await? {
            if mapping.expire_at > Utc::now()
                && distinct_ids.iter().any(|id| id == &mapping.distinct_id)
            {
                live.push(mapping);
            }
        }
    }
    if live.is_empty() {
        return Ok(0);
    }
    let stored = live.iter().map(|mapping| mapping.version).max().unwrap_or(0);
    let version = u64::try_from(Utc::now().timestamp_micros())?.max(stored.saturating_add(1));
    let expire_at = Utc::now().with_nanosecond(0).unwrap_or_else(Utc::now);
    let mut insert = client
        .insert_unescaped::<Row<'_>>("turmeric.person_distinct_id")
        .await?
        .with_setting("async_insert", "0");
    for mapping in &live {
        insert
            .write(&Row {
                project_id: project,
                distinct_id: &mapping.distinct_id,
                person_id: &mapping.person_id,
                version,
                expire_at,
            })
            .await?;
    }
    insert.end().await?;
    u32::try_from(live.len()).context("too many identity rows to erase")
}

async fn read_person_aliases(
    client: &Client,
    project: &str,
    hashes: &[String],
) -> Result<Vec<Mapping>> {
    let placeholders = vec!["?"; hashes.len()].join(", ");
    let mut query = client
        .query(&format!(
            "SELECT distinct_id, person_id, version, expire_at FROM turmeric.person_distinct_id FINAL \
             WHERE project_id = ? AND expire_at > now() \
             AND hex(SHA256(person_id)) IN ({placeholders})"
        ))
        .bind(project);
    for hash in hashes {
        query = query.bind(hash.as_str());
    }
    Ok(query.fetch_all::<Mapping>().await?)
}

async fn read_exact(client: &Client, project: &str, hashes: &[String]) -> Result<Vec<Mapping>> {
    let placeholders = vec!["?"; hashes.len()].join(", ");
    let mut query = client
        .query(&format!(
            "SELECT distinct_id, person_id, version, expire_at FROM turmeric.person_distinct_id FINAL \
             WHERE project_id = ? AND hex(SHA256(distinct_id)) IN ({placeholders})"
        ))
        .bind(project);
    for hash in hashes {
        query = query.bind(hash.as_str());
    }
    Ok(query.fetch_all::<Mapping>().await?)
}

#[cfg(test)]
mod tests {
    use super::{Current, identity_hash, live_aliases, visible};
    use chrono::{TimeDelta, Utc};
    use std::collections::HashMap;

    #[test]
    fn identity_hash_matches_clickhouse_hex() {
        // ClickHouse `hex(SHA256('abc'))`, uppercase.
        assert_eq!(
            identity_hash("abc"),
            "BA7816BF8F01CFEA414140DE5DAE2223B00361A396177A9CB410FF61F20015AD"
        );
    }

    #[test]
    fn live_aliases_counts_only_one_person() {
        let now = Utc::now();
        let live = now + TimeDelta::seconds(1);
        let mut aliases = HashMap::new();
        aliases.insert("alice", HashMap::from([("a", live), ("expired", now)]));
        aliases.insert("bob", HashMap::from([("b", live)]));
        assert_eq!(live_aliases(&aliases, "alice", now), 1);
        assert_eq!(live_aliases(&aliases, "bob", now), 1);
        assert_eq!(live_aliases(&aliases, "carol", now), 0);
    }

    #[test]
    fn identity_visibility_is_strictly_future() {
        let now = Utc::now();
        assert!(
            visible(
                Current {
                    person_id: "x",
                    expire_at: now,
                },
                now
            )
            .is_none()
        );
        assert!(
            visible(
                Current {
                    person_id: "x",
                    expire_at: now + TimeDelta::seconds(1),
                },
                now
            )
            .is_some()
        );
    }
}

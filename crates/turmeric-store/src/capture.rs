//! Capture-channel row mapping. JSON strings retain structured redacted payloads.
use anyhow::{Context as _, Result};
use chrono::{DateTime, TimeDelta, Utc};
use clickhouse::Client;
use serde::Serialize;
use sha2::{Digest, Sha256};
use turmeric_protocol::{ingested::*, replay_index::*};
use uuid::Uuid;

macro_rules! capture_row {
    ($name:ident { $($field:ident: $ty:ty),* $(,)? }) => {
        #[derive(clickhouse::Row, Serialize)]
        struct $name<'a> {
            project_id: &'a str,
            #[serde(with = "clickhouse::serde::uuid")]
            uuid: Uuid,
            session_id: &'a str,
            distinct_id: &'a str,
            #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
            ts: DateTime<Utc>,
            #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
            client_ts: DateTime<Utc>,
            #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
            received_at: DateTime<Utc>,
            #[serde(with = "clickhouse::serde::chrono::datetime")]
            expire_at: DateTime<Utc>,
            $($field: $ty),*
        }
    };
}
capture_row!(NetworkRow {
    method: &'a str, url: &'a str, host: String, path: String,
    status: Option<u16>, initiator: &'a str, start: f64, duration: f64,
    timing: String, request_headers: &'a std::collections::BTreeMap<String, String>,
    response_headers: &'a std::collections::BTreeMap<String, String>,
    request_body: String, response_body: String, trace_id: &'a str, span_id: &'a str, error: &'a str,
});
capture_row!(ErrorRow {
    kind: &'a str, level: &'a str, r#type: &'a str, message: &'a str,
    raw_stack: String, fingerprint: String, args: String, release: &'a str, url: &'a str,
});
capture_row!(VitalRow {
    name: &'a str, value: f64, rating: &'a str, navigation_type: &'a str,
    attribution: String, loaf_scripts: String, profile_ref: &'a str,
});

fn expiry(ts: DateTime<Utc>, days: u32) -> Result<DateTime<Utc>> {
    ts.checked_add_signed(TimeDelta::try_days(i64::from(days)).context("retention out of range")?)
        .context("expire_at out of range")
}

fn network_row<'a>(batch: &'a IngestedNetwork, r: &'a IngestedNetworkRecord, days: u32) -> Result<NetworkRow<'a>> {
    let url = url::Url::parse(&r.url).context("network URL")?;
    Ok(NetworkRow {
        project_id: &batch.project_id, uuid: r.uuid, session_id: &r.session_id,
        distinct_id: &r.distinct_id, ts: r.ts, client_ts: r.client_ts,
        received_at: batch.received_at, expire_at: expiry(r.ts, days)?,
        method: &r.method, url: &r.url, host: url.host_str().unwrap_or_default().into(), path: url.path().into(),
        status: r.status, initiator: &r.initiator, start: r.start, duration: r.duration,
        timing: serde_json::to_string(&r.timing)?, request_headers: &r.request_headers,
        response_headers: &r.response_headers, request_body: serde_json::to_string(&r.request_body)?,
        response_body: serde_json::to_string(&r.response_body)?, trace_id: &r.trace_id,
        span_id: &r.span_id, error: r.error.as_deref().unwrap_or_default(),
    })
}

fn error_row<'a>(batch: &'a IngestedErrors, r: &'a IngestedErrorRecord, days: u32) -> Result<ErrorRow<'a>> {
    // Until symbolication supplies in_app flags, same-origin frames are the
    // provisional application frames. Exclude message text (often contains PII).
    let origin = url::Url::parse(&r.url).ok().map(|u| u.origin());
    let mut hash = Sha256::new();
    hash.update(serde_json::to_vec(&r.type_name)?);
    for frame in r.stack.iter().filter(|f| {
        origin.as_ref().is_some_and(|origin| url::Url::parse(&f.url).is_ok_and(|u| &u.origin() == origin))
    }).take(5) {
        hash.update(serde_json::to_vec(frame)?);
    }
    Ok(ErrorRow {
        project_id: &batch.project_id, uuid: r.uuid, session_id: &r.session_id,
        distinct_id: &r.distinct_id, ts: r.ts, client_ts: r.client_ts,
        received_at: batch.received_at, expire_at: expiry(r.ts, days)?,
        kind: &r.kind, level: r.level.as_deref().unwrap_or_default(), r#type: &r.type_name,
        message: &r.message, raw_stack: serde_json::to_string(&r.stack)?,
        fingerprint: format!("{:x}", hash.finalize()), args: serde_json::to_string(&r.args)?,
        release: &r.release, url: &r.url,
    })
}

fn vital_row<'a>(batch: &'a IngestedVitals, r: &'a IngestedVitalRecord, days: u32) -> Result<VitalRow<'a>> {
    Ok(VitalRow {
        project_id: &batch.project_id, uuid: r.uuid, session_id: &r.session_id,
        distinct_id: &r.distinct_id, ts: r.ts, client_ts: r.client_ts,
        received_at: batch.received_at, expire_at: expiry(r.ts, days)?,
        name: &r.name, value: r.value, rating: r.rating.as_deref().unwrap_or_default(),
        navigation_type: r.navigation_type.as_deref().unwrap_or_default(),
        attribution: serde_json::to_string(&r.attribution)?, loaf_scripts: serde_json::to_string(&r.loaf_scripts)?,
        profile_ref: r.profile.as_deref().unwrap_or_default(),
    })
}

#[derive(clickhouse::Row, Serialize)]
struct ReplayRow<'a> {
    project_id: &'a str, session_id: &'a str, seq: u64, object_key: &'a str,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    first_ts: DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    last_ts: DateTime<Utc>,
    bytes: u64, raw_bytes: u64, asset_refs: &'a [String], key_ref: &'a str,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    received_at: DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime")]
    expire_at: DateTime<Utc>,
}
fn replay_row<'a>(batch: &'a IngestedReplayIndex, r: &'a ReplayChunk, days: u32) -> Result<ReplayRow<'a>> {
    Ok(ReplayRow {
        project_id: &batch.project_id, session_id: &r.session_id, seq: r.seq, object_key: &r.object_key,
        first_ts: r.first_ts, last_ts: r.last_ts, bytes: r.bytes, raw_bytes: r.raw_bytes,
        asset_refs: &r.asset_refs, key_ref: &r.key_ref, received_at: r.received_at,
        expire_at: expiry(r.last_ts, days)?,
    })
}

macro_rules! channel_insert {
    ($fn:ident, $batch:ty, $row:ident, $map:ident, $table:literal) => {
        pub async fn $fn(client: &Client, batch: &$batch, token: &str, days: u32) -> Result<()> {
            // Map before opening the insert so invalid retention cannot partially store a batch.
            let rows = batch.records.iter().map(|r| $map(batch, r, days)).collect::<Result<Vec<_>>>()?;
            if rows.is_empty() { return Ok(()); }
            let mut insert = client.insert_unescaped::<$row<'_>>($table).await?
                .with_setting("insert_deduplication_token", token)
                .with_setting("deduplicate_blocks_in_dependent_materialized_views", "1")
                .with_setting("async_insert", "0");
            for row in &rows { insert.write(row).await?; }
            insert.end().await?;
            Ok(())
        }
    };
}
channel_insert!(insert_network, IngestedNetwork, NetworkRow, network_row, "turmeric.network");
channel_insert!(insert_errors, IngestedErrors, ErrorRow, error_row, "turmeric.errors");
channel_insert!(insert_vitals, IngestedVitals, VitalRow, vital_row, "turmeric.vitals");
channel_insert!(insert_replay, IngestedReplayIndex, ReplayRow, replay_row, "turmeric.replay_index");

//! Capture-channel row mapping. JSON strings retain structured redacted payloads.
use anyhow::{Context as _, Result};
use chrono::{DateTime, TimeDelta, Utc};
use clickhouse::Client;
use serde::Serialize;

use turmeric_protocol::{ingested::*, replay_index::*};
use turmeric_symbolicate::{
    Artifacts, ErrorInput, MAX_SYMBOLICATED_BYTES_PER_BATCH, SymbolicatedError, SymbolicationBudget,
};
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
capture_row!(NetworkRow {interaction_id:&'a str,
    method: &'a str, url: &'a str, host: String, path: String,
    status: Option<u16>, initiator: &'a str, start: f64, duration: f64,
    timing: String, request_headers: &'a std::collections::BTreeMap<String, String>,
    response_headers: &'a std::collections::BTreeMap<String, String>,
    request_body: String, response_body: String, trace_id: &'a str, span_id: &'a str, error: &'a str,
});
capture_row!(ErrorRow {interaction_id:&'a str,
    kind: &'a str, level: &'a str, r#type: &'a str, count: u32, message: &'a str,
    raw_stack: String, fingerprint: String, symbolicated_stack: String, args: String, release: &'a str, url: &'a str,
});
capture_row!(VitalRow {
    name: &'a str, value: f64, rating: &'a str, navigation_type: &'a str,
    attribution: String, loaf_scripts: String, profile_ref: &'a str,
    url: &'a str, release: &'a str,
});

fn expiry(ts: DateTime<Utc>, days: u32) -> Result<DateTime<Utc>> {
    ts.checked_add_signed(TimeDelta::try_days(i64::from(days)).context("retention out of range")?)
        .context("expire_at out of range")
}
/// Host and path for endpoint grouping. Ingest accepts any redacted URL string,
/// and `redact_url` can produce relative references or redacted authorities that
/// WHATWG parsing rejects. Those rows keep the URL with an empty host; a
/// relative reference keeps its textual path. An unparseable URL must never
/// withhold its batch, or the writer would retry it forever.
fn network_components(url: &str) -> (String, String) {
    let parsed = url::Url::parse(url).ok().or_else(|| {
        // A scheme-relative reference (`//host/path`) needs a base only to be
        // parsed; the synthetic scheme is not stored.
        url.starts_with("//")
            .then(|| url::Url::parse(&format!("http:{url}")).ok())
            .flatten()
    });
    match parsed {
        Some(parsed) => (
            parsed.host_str().unwrap_or_default().to_owned(),
            parsed.path().to_owned(),
        ),
        None => {
            let path = if url.starts_with('/') {
                url.find(['?', '#']).map_or(url, |end| &url[..end])
            } else {
                ""
            };
            (String::new(), path.to_owned())
        }
    }
}

fn network_row<'a>(
    batch: &'a IngestedNetwork,
    r: &'a IngestedNetworkRecord,
    days: u32,
) -> Result<NetworkRow<'a>> {
    let (host, path) = network_components(&r.url);
    Ok(NetworkRow {
        interaction_id: &r.interaction_id,
        project_id: &batch.project_id,
        uuid: r.uuid,
        session_id: &r.session_id,
        distinct_id: &r.distinct_id,
        ts: r.ts,
        client_ts: r.client_ts,
        received_at: batch.received_at,
        expire_at: expiry(r.ts, days)?,
        method: &r.method,
        url: &r.url,
        host,
        path,
        status: r.status,
        initiator: &r.initiator,
        start: r.start,
        duration: r.duration,
        timing: serde_json::to_string(&r.timing)?,
        request_headers: &r.request_headers,
        response_headers: &r.response_headers,
        request_body: serde_json::to_string(&r.request_body)?,
        response_body: serde_json::to_string(&r.response_body)?,
        trace_id: &r.trace_id,
        span_id: &r.span_id,
        error: r.error.as_deref().unwrap_or_default(),
    })
}

fn error_row<'a>(
    batch: &'a IngestedErrors,
    r: &'a IngestedErrorRecord,
    symbolicated: &SymbolicatedError,
    days: u32,
) -> Result<ErrorRow<'a>> {
    Ok(ErrorRow {
        interaction_id: &r.interaction_id,
        project_id: &batch.project_id,
        uuid: r.uuid,
        session_id: &r.session_id,
        distinct_id: &r.distinct_id,
        ts: r.ts,
        client_ts: r.client_ts,
        received_at: batch.received_at,
        expire_at: expiry(r.ts, days)?,
        kind: &r.kind,
        level: r.level.as_deref().unwrap_or_default(),
        r#type: &r.type_name,
        count: r.count,
        message: &r.message,
        raw_stack: serde_json::to_string(&r.stack)?,
        fingerprint: symbolicated.fingerprint.clone(),
        symbolicated_stack: serde_json::to_string(&symbolicated.frames)?,
        args: serde_json::to_string(&r.args)?,
        release: &r.release,
        url: &r.url,
    })
}

fn vital_row<'a>(
    batch: &'a IngestedVitals,
    r: &'a IngestedVitalRecord,
    days: u32,
) -> Result<VitalRow<'a>> {
    Ok(VitalRow {
        project_id: &batch.project_id,
        uuid: r.uuid,
        session_id: &r.session_id,
        distinct_id: &r.distinct_id,
        ts: r.ts,
        client_ts: r.client_ts,
        received_at: batch.received_at,
        expire_at: expiry(r.ts, days)?,
        name: &r.name,
        value: r.value,
        rating: r.rating.as_deref().unwrap_or_default(),
        navigation_type: r.navigation_type.as_deref().unwrap_or_default(),
        attribution: serde_json::to_string(&r.attribution)?,
        loaf_scripts: serde_json::to_string(&r.loaf_scripts)?,
        profile_ref: r.profile.as_deref().unwrap_or_default(),
        url: &r.url,
        release: &r.release,
    })
}

#[derive(clickhouse::Row, Serialize)]
struct ReplayRow<'a> {
    project_id: &'a str,
    session_id: &'a str,
    distinct_id: &'a str,
    seq: u64,
    object_key: &'a str,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    first_ts: DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    last_ts: DateTime<Utc>,
    bytes: u64,
    bytes_stored: u64,
    raw_bytes: u64,
    asset_refs: &'a [String],
    key_ref: &'a str,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    received_at: DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime")]
    expire_at: DateTime<Utc>,
}
fn replay_row<'a>(
    batch: &'a IngestedReplayIndex,
    r: &'a ReplayChunk,
    days: u32,
) -> Result<ReplayRow<'a>> {
    Ok(ReplayRow {
        project_id: &batch.project_id,
        session_id: &r.session_id,
        distinct_id: &r.distinct_id,
        seq: r.seq,
        object_key: &r.object_key,
        first_ts: r.first_ts,
        last_ts: r.last_ts,
        // Messages queued before `bytes_stored` existed carry no asset
        // attribution; count their ciphertext rather than dropping them.
        bytes: r.bytes,
        bytes_stored: if r.bytes_stored == 0 {
            r.bytes
        } else {
            r.bytes_stored
        },
        raw_bytes: r.raw_bytes,
        asset_refs: &r.asset_refs,
        key_ref: &r.key_ref,
        received_at: r.received_at,
        expire_at: expiry(r.last_ts, days)?,
    })
}

macro_rules! channel_insert {
    ($fn:ident, $batch:ty, $row:ident, $map:ident, $table:literal) => {
        pub async fn $fn(client: &Client, batch: &$batch, token: &str, days: u32) -> Result<()> {
            // Map before opening the insert so invalid retention cannot partially store a batch.
            let rows = batch
                .records
                .iter()
                .map(|r| $map(batch, r, days))
                .collect::<Result<Vec<_>>>()?;
            if rows.is_empty() {
                return Ok(());
            }
            let mut insert = client
                .insert_unescaped::<$row<'_>>($table)
                .await?
                .with_setting("insert_deduplication_token", token)
                .with_setting("deduplicate_blocks_in_dependent_materialized_views", "1")
                .with_setting("async_insert", "0");
            for row in &rows {
                insert.write(row).await?;
            }
            insert.end().await?;
            Ok(())
        }
    };
}
channel_insert!(
    insert_network,
    IngestedNetwork,
    NetworkRow,
    network_row,
    "turmeric.network"
);
/// Symbolicates every record of one errors batch under one shared
/// [`MAX_SYMBOLICATED_BYTES_PER_BATCH`] budget and one map work cap, then maps
/// each row. The budget outlives the records, so a later record cannot resolve
/// after an earlier one spent its output bytes or its map fetches/parses.
/// `insert_errors` is the only production caller; the split keeps the budget
/// testable without ClickHouse.
async fn error_rows<'a>(
    batch: &'a IngestedErrors,
    days: u32,
    symbolicator: &mut turmeric_symbolicate::Symbolicator,
    artifacts: &mut impl Artifacts,
) -> Result<Vec<ErrorRow<'a>>> {
    let mut budget = SymbolicationBudget::new(MAX_SYMBOLICATED_BYTES_PER_BATCH);
    let mut rows = Vec::with_capacity(batch.records.len());
    for record in &batch.records {
        let symbolicated = symbolicator
            .symbolicate(
                artifacts,
                ErrorInput {
                    project: &batch.project_id,
                    release: &record.release,
                    page: &record.url,
                    exception_type: &record.type_name,
                    message: &record.message,
                    stack: &record.stack,
                },
                &mut budget,
            )
            .await;
        rows.push(error_row(batch, record, &symbolicated, days)?);
    }
    Ok(rows)
}

pub async fn insert_errors(
    client: &Client,
    batch: &IngestedErrors,
    token: &str,
    days: u32,
    symbolicator: &mut turmeric_symbolicate::Symbolicator,
    artifacts: &mut crate::symbolicate::StoredMaps,
) -> Result<()> {
    let rows = error_rows(batch, days, symbolicator, artifacts).await?;
    if rows.is_empty() {
        return Ok(());
    }
    let mut insert = client
        .insert_unescaped::<ErrorRow<'_>>("turmeric.errors")
        .await?
        .with_setting("insert_deduplication_token", token)
        .with_setting("deduplicate_blocks_in_dependent_materialized_views", "1")
        .with_setting("async_insert", "0");
    for row in &rows {
        insert.write(row).await?;
    }
    insert.end().await?;
    Ok(())
}
channel_insert!(
    insert_vitals,
    IngestedVitals,
    VitalRow,
    vital_row,
    "turmeric.vitals"
);
channel_insert!(
    insert_replay,
    IngestedReplayIndex,
    ReplayRow,
    replay_row,
    "turmeric.replay_index"
);

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn fixture(channel: &str) -> Value {
        let fixtures: Value =
            serde_json::from_str(include_str!("../tests/capture-fixtures.json")).unwrap();
        let mut batch = fixtures[channel].clone();
        batch["project_id"] = json!("project");
        batch["batch_id"] = json!("batch");
        batch["received_at"] = json!("2026-10-23T12:00:02Z");
        batch["sent_at"] = json!("2026-10-23T12:00:01Z");
        batch["skew_ms"] = json!(0);
        batch["attempt"] = json!(1);
        batch["token_session_id"] = json!("sdk-session");
        for r in batch["records"].as_array_mut().unwrap() {
            r["uuid"] = json!(Uuid::nil());
            r["distinct_id"] = json!("anon");
            r["session_id"] = json!("sdk-session");
            r["ts"] = json!("2026-10-23T12:00:00Z");
            r["client_ts"] = r["ts"].clone();
        }
        batch
    }

    #[test]
    fn network_preserves_redacted_bodies_and_derives_endpoint_components() {
        let batch: IngestedNetwork = serde_json::from_value(fixture("network")).unwrap();
        let row = network_row(&batch, &batch.records[0], 30).unwrap();
        assert_eq!(
            (row.host.as_str(), row.path.as_str()),
            ("app.test", "/api/items")
        );
        assert_eq!(row.status, Some(503));
        assert_eq!(row.expire_at, row.ts + TimeDelta::days(30));
        assert_eq!(
            serde_json::from_str::<Value>(&row.response_body).unwrap()["original_size"],
            4096
        );
        assert_eq!(row.request_headers["authorization"], "[REDACTED]");
    }

    #[test]
    fn network_components_survive_redacted_references_that_url_parse_rejects() {
        let batch: IngestedNetwork = serde_json::from_value(fixture("network")).unwrap();
        let mut record = batch.records[0].clone();
        record.url = "/callback?code=[REDACTED:oauth]".into();
        let row = network_row(&batch, &record, 30).expect("relative URL maps");
        assert_eq!((row.host.as_str(), row.path.as_str()), ("", "/callback"));
        assert_eq!(row.url, "/callback?code=[REDACTED:oauth]");

        record.url = "https://[REDACTED:digits].example.com/p?code=[REDACTED:oauth]".into();
        let row = network_row(&batch, &record, 30).expect("redacted host maps");
        assert_eq!((row.host.as_str(), row.path.as_str()), ("", ""));

        record.url = "//host.test/cb?code=[REDACTED:oauth]".into();
        let row = network_row(&batch, &record, 30).expect("scheme-relative URL maps");
        assert_eq!((row.host.as_str(), row.path.as_str()), ("host.test", "/cb"));
    }

    fn symbolicated(
        fingerprint: &str,
        frames: Vec<turmeric_symbolicate::Frame>,
    ) -> SymbolicatedError {
        SymbolicatedError {
            frames,
            fingerprint: fingerprint.into(),
        }
    }

    #[test]
    fn error_row_carries_symbolicated_fields() {
        let mut batch: IngestedErrors = serde_json::from_value(fixture("errors")).unwrap();
        batch.records[0].count = 3;
        let raw = batch.records[0].stack[0].clone();
        let frame = turmeric_symbolicate::Frame {
            raw: raw.clone(),
            in_app: true,
            original: None,
            reason: Some(turmeric_symbolicate::Reason::MissingMap),
        };
        let row = error_row(
            &batch,
            &batch.records[0],
            &symbolicated("v1:abc", vec![frame]),
            365,
        )
        .unwrap();
        assert_eq!(row.fingerprint, "v1:abc");
        assert_eq!(row.count, 3);
        let frames: Value = serde_json::from_str(&row.symbolicated_stack).unwrap();
        assert_eq!(frames[0]["reason"], "missing_map");
        assert_eq!(frames[0]["raw"]["url"], raw.url);
        let raws: Value = serde_json::from_str(&row.raw_stack).unwrap();
        assert_eq!(raws[0]["url"], raw.url);
    }

    #[test]
    fn vital_retains_attribution_and_profile() {
        let batch: IngestedVitals = serde_json::from_value(fixture("vitals")).unwrap();
        let row = vital_row(&batch, &batch.records[0], 365).unwrap();
        assert_eq!(row.value, 2500.0);
        assert_eq!(row.profile_ref, "profiles/session/1");
        assert_eq!(row.url, "https://app.test/home");
        assert_eq!(row.release, "1.2.3");
        assert_eq!(
            serde_json::from_str::<Value>(&row.attribution).unwrap()["element"],
            "#hero"
        );
        // Older NATS messages without url/release default cleanly to empty strings.
        let legacy = vital_row(&batch, &batch.records[2], 365).unwrap();
        assert_eq!(legacy.url, "");
        assert_eq!(legacy.release, "");
    }

    #[test]
    fn replay_expiry_uses_chunk_end_and_preserves_pointer() {
        let batch: IngestedReplayIndex = serde_json::from_value(fixture("replay_index")).unwrap();
        let row = replay_row(&batch, &batch.records[0], 365).unwrap();
        assert_eq!(row.expire_at, row.last_ts + TimeDelta::days(365));
        assert_eq!((row.seq, row.bytes, row.raw_bytes), (7, 100, 500));
        assert_eq!(row.asset_refs, ["assets/hash"]);
        assert_eq!(row.key_ref, "keys/session");
    }

    #[test]
    fn old_replay_index_messages_fall_back_to_ciphertext_bytes() {
        let mut value = fixture("replay_index");
        value["records"][0]
            .as_object_mut()
            .unwrap()
            .remove("bytes_stored");
        let batch: IngestedReplayIndex = serde_json::from_value(value).unwrap();
        assert_eq!(batch.records[0].bytes_stored, 0);
        let row = replay_row(&batch, &batch.records[0], 365).unwrap();
        assert_eq!(row.bytes_stored, row.bytes);
    }

    #[tokio::test]
    async fn error_batch_budget_is_shared_across_records_and_stops_resolution() {
        use std::cell::Cell;

        struct OneMap {
            body: Vec<u8>,
            reads: Cell<usize>,
        }
        impl Artifacts for OneMap {
            fn map(
                &self,
                _: &str,
                _: usize,
            ) -> std::result::Result<&[u8], turmeric_symbolicate::Reason> {
                self.reads.set(self.reads.get() + 1);
                Ok(&self.body)
            }
        }

        // One frame's raw and escaped source bytes fit, the next does not.
        let source_len = MAX_SYMBOLICATED_BYTES_PER_BATCH / 2 - 64;
        let source = "a".repeat(source_len);
        let body =
            format!(r#"{{"version":3,"sources":["{source}"],"names":[],"mappings":"AAAA"}}"#);
        let mut maps = OneMap {
            body: body.into_bytes(),
            reads: Cell::new(0),
        };

        let mut batch: IngestedErrors = serde_json::from_value(fixture("errors")).unwrap();
        assert_eq!(batch.records.len(), 2);
        let raws = ["one.js", "two.js"].map(|file| IngestedStackFrame {
            url: format!("https://app.test/assets/{file}"),
            function: "minified".into(),
            line: Some(1),
            column: Some(1),
        });
        for (record, raw) in batch.records.iter_mut().zip(&raws) {
            record.stack = vec![raw.clone(); 200];
        }
        let mut symbolicator = turmeric_symbolicate::Symbolicator::new(
            turmeric_symbolicate::DEFAULT_CACHE_BYTES,
            turmeric_telemetry::Metrics::in_memory(),
        );
        let rows = error_rows(&batch, 30, &mut symbolicator, &mut maps)
            .await
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(
            maps.reads.get(),
            1,
            "the second record must not load its map after the first spent the budget"
        );

        let mut retained = 0;
        for (index, row) in rows.iter().enumerate() {
            let raw_stack: Value = serde_json::from_str(&row.raw_stack).unwrap();
            assert_eq!(raw_stack.as_array().unwrap().len(), 200);
            let frames: Value = serde_json::from_str(&row.symbolicated_stack).unwrap();
            let frames = frames.as_array().unwrap();
            assert_eq!(frames.len(), 200, "every raw frame is stored");
            for (frame_index, frame) in frames.iter().enumerate() {
                assert_eq!(frame["raw"]["url"], raws[index].url);
                if index == 0 && frame_index == 0 {
                    let source = frame["original"]["source"].as_str().unwrap();
                    assert_eq!(source.len(), source_len);
                    assert!(frame["reason"].is_null());
                    retained += source.len();
                } else {
                    assert!(frame["original"].is_null());
                    assert_eq!(frame["reason"], "budget_exhausted");
                }
            }
        }
        assert!(retained <= MAX_SYMBOLICATED_BYTES_PER_BATCH);
    }
}

use std::path::PathBuf;

use schemars::{Schema, schema_for};
use turmeric_protocol::wire::Batch;

fn schema_path() -> PathBuf {
    PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/wire.schema.json"
    ))
}

/// The wire schema is the batch schema plus the ingest response vocabulary the
/// SDK must tolerate. Both halves are schemars output, so serialization goes
/// through `Schema` once to keep schemars' canonical keyword order.
fn generated() -> String {
    let mut schema = schema_for!(Batch)
        .to_value()
        .as_object()
        .expect("batch schema is an object")
        .clone();
    let mut response = schema_for!(turmeric_protocol::warnings::IngestResponse)
        .to_value()
        .as_object()
        .expect("response schema is an object")
        .clone();
    let defs = schema
        .get_mut("$defs")
        .and_then(serde_json::Value::as_object_mut)
        .expect("batch definitions");
    response.remove("$schema");
    let response_defs = response.remove("$defs");
    if let Some(response_defs) = response_defs.and_then(|v| v.as_object().cloned()) {
        defs.extend(response_defs);
    }
    defs.insert("IngestResponse".into(), serde_json::Value::Object(response));
    let mut text = serde_json::to_string_pretty(&Schema::from(schema)).expect("schema serializes");
    text.push('\n');
    text
}

#[test]
fn wire_schema_is_current() {
    let path = schema_path();
    let want = generated();
    if std::env::var_os("UPDATE_SPEC").is_some() {
        std::fs::write(&path, &want).expect("write spec/wire.schema.json");
        return;
    }
    let have = std::fs::read_to_string(&path).unwrap_or_default();
    assert!(
        have == want,
        "spec/wire.schema.json is stale; regenerate with \
         UPDATE_SPEC=1 cargo test -p turmeric-protocol wire_schema_is_current"
    );
}

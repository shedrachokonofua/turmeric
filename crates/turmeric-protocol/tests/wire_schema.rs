use std::path::PathBuf;

use schemars::schema_for;
use turmeric_protocol::wire::Batch;

fn schema_path() -> PathBuf {
    PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/wire.schema.json"
    ))
}

fn generated() -> String {
    let mut schema = serde_json::to_value(schema_for!(Batch)).expect("batch schema");
    let response = serde_json::to_value(schema_for!(turmeric_protocol::warnings::IngestResponse)).expect("response schema");
    let defs = schema["$defs"].as_object_mut().expect("definitions");
    if let Some(response_defs) = response.get("$defs").and_then(|v| v.as_object()) {
        defs.extend(response_defs.clone());
    }
    let mut response = response;
    response.as_object_mut().unwrap().remove("$defs");
    response.as_object_mut().unwrap().remove("$schema");
    defs.insert("IngestResponse".into(), response);
    let mut text = serde_json::to_string_pretty(&schema).expect("schema serializes");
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

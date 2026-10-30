use std::path::PathBuf;

use schemars::{Schema, schema_for};
use turmeric_query::DefinitionInput;

fn spec_dir() -> PathBuf {
    PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec"))
}

/// The definition schema is schemars output plus fixed contract metadata,
/// serialized through `Schema` once so the keyword order stays canonical.
fn generated() -> String {
    let mut schema = schema_for!(DefinitionInput)
        .to_value()
        .as_object()
        .expect("definition schema is an object")
        .clone();
    schema.insert(
        "$id".into(),
        "https://turmeric.dev/spec/definition.schema.json".into(),
    );
    schema.insert("title".into(), "Definition PUT request".into());
    schema.insert(
        "description".into(),
        "PUT /api/v1/projects/{project UUID}/definitions/{virtual-events|property-rules|lookup-tables|endpoint-patterns}/{name}. \
         The URL kind selects the alternative: endpoint patterns use the URL-encoded pattern as name and accept an empty \
         document. Documents are closed typed data: unknown fields, including SQL, are rejected, and rows are only \
         allowed for lookup tables. The API also enforces semantic rules (filter operator against value type, \
         expression types, raw-only sources) and returns an RFC 9457 problem for invalid input."
            .into(),
    );
    let mut text = serde_json::to_string_pretty(&Schema::from(schema)).expect("schema serializes");
    text.push('\n');
    text
}

#[test]
fn definition_schema_is_current() {
    let path = spec_dir().join("definition.schema.json");
    let want = generated();
    if std::env::var_os("UPDATE_SPEC").is_some() {
        std::fs::write(&path, &want).expect("write spec/definition.schema.json");
        return;
    }
    let have = std::fs::read_to_string(&path).unwrap_or_default();
    assert!(
        have == want,
        "spec/definition.schema.json is stale; regenerate with \
         UPDATE_SPEC=1 cargo test -p turmeric-query definition_schema_is_current"
    );
}

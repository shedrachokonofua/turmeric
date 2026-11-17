use std::path::PathBuf;

use schemars::{Schema, schema_for};
use turmeric_query::PolicyDocument;

fn spec_dir() -> PathBuf {
    PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec"))
}

/// The access policy schema is schemars output plus fixed contract metadata,
/// serialized through `Schema` once so the keyword order stays canonical.
fn generated() -> String {
    let mut schema = schema_for!(PolicyDocument)
        .to_value()
        .as_object()
        .expect("policy schema is an object")
        .clone();
    schema.insert(
        "$id".into(),
        "https://turmeric.dev/spec/access-policy.schema.json".into(),
    );
    schema.insert("title".into(), "Project access policy".into());
    schema.insert(
        "description".into(),
        "A validated project access policy (spec §10, §11). Hidden physical columns use \
         events.<column>; hidden JSON keys use event.<key> and person.<key>, with the remainder \
         after the first dot as the exact key. The group.<group_type>.<key> namespace is \
         reserved and rejected until a group store exists, as are derived:<name> keys. \
         data_view entries are mandatory typed row predicates using the insight filter \
         operator, value, null and presence semantics; every predicate applies while hidden \
         selectors are unioned. Unknown fields and unsupported restrictions are rejected, \
         never accepted and ignored."
            .into(),
    );
    let mut text = serde_json::to_string_pretty(&Schema::from(schema)).expect("schema serializes");
    text.push('\n');
    text
}

#[test]
fn policy_schema_is_current() {
    let path = spec_dir().join("access-policy.schema.json");
    let want = generated();
    if std::env::var_os("UPDATE_SPEC").is_some() {
        std::fs::write(&path, &want).expect("write spec/access-policy.schema.json");
        return;
    }
    let have = std::fs::read_to_string(&path).unwrap_or_default();
    assert!(
        have == want,
        "spec/access-policy.schema.json is stale; regenerate with \
         UPDATE_SPEC=1 cargo test -p turmeric-query policy_schema_is_current"
    );
}

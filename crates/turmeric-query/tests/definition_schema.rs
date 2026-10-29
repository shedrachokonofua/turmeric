use schemars::{Schema, schema_for};
use turmeric_query::DefinitionInput;

#[test]
fn definition_schema_is_current() {
    let mut schema = schema_for!(DefinitionInput).to_value();
    schema.as_object_mut().unwrap().insert(
        "$id".into(),
        "https://turmeric.dev/spec/definition.schema.json".into(),
    );
    let mut want = serde_json::to_string_pretty(&Schema::try_from(schema).unwrap()).unwrap();
    want.push('\n');
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/definition.schema.json");
    if std::env::var_os("UPDATE_SPEC").is_some() {
        std::fs::write(path, want).unwrap();
        return;
    }
    assert_eq!(std::fs::read_to_string(path).unwrap(), want,
        "regenerate with UPDATE_SPEC=1 cargo test -p turmeric-query definition_schema_is_current");
}

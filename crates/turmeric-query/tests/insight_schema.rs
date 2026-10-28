use std::path::PathBuf;

use schemars::{Schema, schema_for};
use turmeric_query::{Insight, InsightProblem};

fn spec_dir() -> PathBuf {
    PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec"))
}

/// The insight schema is the [`Insight`] document plus the problem-details
/// contract, both schemars output, serialized through `Schema` once so the
/// keyword order stays canonical.
fn generated() -> String {
    let mut schema = schema_for!(Insight)
        .to_value()
        .as_object()
        .expect("insight schema is an object")
        .clone();
    schema.insert(
        "$id".into(),
        serde_json::Value::String("https://turmeric.dev/spec/insight.schema.json".into()),
    );
    let mut problem = schema_for!(InsightProblem)
        .to_value()
        .as_object()
        .expect("problem schema is an object")
        .clone();
    let defs = schema
        .get_mut("$defs")
        .and_then(serde_json::Value::as_object_mut)
        .expect("insight definitions");
    problem.remove("$schema");
    let problem_defs = problem.remove("$defs");
    if let Some(problem_defs) = problem_defs.and_then(|value| value.as_object().cloned()) {
        defs.extend(problem_defs);
    }
    defs.insert("InsightProblem".into(), serde_json::Value::Object(problem));
    let mut text = serde_json::to_string_pretty(&Schema::from(schema)).expect("schema serializes");
    text.push('\n');
    text
}

#[test]
fn insight_schema_is_current() {
    let path = spec_dir().join("insight.schema.json");
    let want = generated();
    if std::env::var_os("UPDATE_SPEC").is_some() {
        std::fs::write(&path, &want).expect("write spec/insight.schema.json");
        return;
    }
    let have = std::fs::read_to_string(&path).unwrap_or_default();
    assert!(
        have == want,
        "spec/insight.schema.json is stale; regenerate with \
         UPDATE_SPEC=1 cargo test -p turmeric-query insight_schema_is_current"
    );
}

#[test]
fn examples_deserialize_and_validate() {
    let dir = spec_dir().join("examples");
    let mut seen = Vec::new();
    for entry in std::fs::read_dir(&dir).expect("spec/examples") {
        let path = entry.expect("entry").path();
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if !name.starts_with("insight-") || !name.ends_with(".json") {
            continue;
        }
        let bytes = std::fs::read(&path).expect("read example");
        turmeric_query::parse(&bytes).unwrap_or_else(|error| {
            panic!("{} failed validation: {error}", path.display());
        });
        seen.push(name.to_owned());
    }
    seen.sort();
    assert_eq!(
        seen,
        [
            "insight-funnels.json",
            "insight-lifecycle.json",
            "insight-paths.json",
            "insight-retention.json",
            "insight-stickiness.json",
            "insight-trends.json",
        ]
    );
}

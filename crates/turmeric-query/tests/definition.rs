//! Closed definition documents: serde shape, kind selection and semantics.
use serde_json::{Value, json};
use turmeric_query::DefinitionInput;

fn parse(document: Value) -> DefinitionInput {
    serde_json::from_value(document).expect("definition input parses")
}

fn valid(document: Value, kind: &str) {
    parse(document)
        .validate(kind)
        .unwrap_or_else(|error| panic!("{kind}: {error}"));
}

fn error(document: Value, kind: &str) -> String {
    parse(document)
        .validate(kind)
        .expect_err("document is invalid")
}

fn rule(expression: Value) -> Value {
    json!({"definition": {"expression": expression}, "rows": {}})
}

fn event(filters: Value) -> Value {
    json!({"definition": {"matchers": [{"event": "click", "filters": filters}]}, "rows": {}})
}

#[test]
fn each_kind_accepts_its_document() {
    valid(
        event(json!([{"source":"event","key":"$pathname","operator":"is_set"}])),
        "virtual-events",
    );
    valid(
        rule(
            json!({"op":"add","left":{"op":"property","property":{"source":"event","key":"price"},"value_type":"number"},"right":{"op":"literal","value":{"type":"number","value":1}}}),
        ),
        "property-rules",
    );
    valid(
        json!({"definition":{"source":{"source":"event","key":"country"},"value_type":"string"},"rows":{"US":{"type":"string","value":"United States"}}}),
        "lookup-tables",
    );
    valid(json!({"definition": {}, "rows": {}}), "endpoint-patterns");
}

#[test]
fn the_url_kind_selects_the_document() {
    let expression = json!({"op":"literal","value":{"type":"string","value":"x"}});
    assert!(error(rule(expression), "virtual-events").contains("property-rules"));
    assert!(
        error(json!({"definition": {}, "rows": {}}), "virtual-events")
            .contains("endpoint-patterns")
    );
    assert!(
        error(json!({"definition": {}, "rows": {}}), "property-rules")
            .contains("endpoint-patterns")
    );
}

#[test]
fn unknown_fields_including_sql_are_rejected() {
    for document in [
        json!({"definition": {"sql": "SELECT 1"}, "rows": {}}),
        json!({"definition": {"matchers": [{"event": "click", "sql": "SELECT 1"}]}, "rows": {}}),
        json!({"definition": {"expression": {"op": "sql", "sql": "SELECT 1"}}, "rows": {}}),
        json!({"definition": {"source": {"source": "event", "key": "x"}, "value_type": "string", "sql": "SELECT 1"}}),
        json!({"definition": {}, "sql": "SELECT 1"}),
        json!({"definition": {"matchers": "click"}}),
        rule(json!({"op":"literal","value":{"type":"string","value":"x","sql":"SELECT 1"}})),
    ] {
        assert!(serde_json::from_value::<DefinitionInput>(document).is_err());
    }
}

#[test]
fn expressions_are_typed() {
    assert!(
        error(
            rule(
                json!({"op":"lower","value":{"op":"literal","value":{"type":"number","value":1}}})
            ),
            "property-rules"
        )
        .contains("lower")
    );
    assert!(error(rule(json!({"op":"add","left":{"op":"literal","value":{"type":"string","value":"a"}},"right":{"op":"literal","value":{"type":"number","value":1}}})), "property-rules").contains("add"));
    assert!(error(rule(json!({"op":"property","property":{"source":"event","key":"derived:x"},"value_type":"string"})), "property-rules").contains("derived"));
    assert!(error(rule(json!({"op":"property","property":{"source":"group","key":"plan"},"value_type":"string"})), "property-rules").contains("group_type"));
}

#[test]
fn virtual_event_filters_reuse_insight_semantics() {
    let mismatch = event(
        json!([{"source":"event","key":"amount","operator":"contains","values":[{"type":"number","value":1}]}]),
    );
    assert!(error(mismatch, "virtual-events").contains("contains"));
    let present = event(
        json!([{"source":"event","key":"amount","operator":"is_set","values":[{"type":"string","value":"x"}]}]),
    );
    assert!(error(present, "virtual-events").contains("is_set"));
    let missing_group = event(
        json!([{"source":"group","key":"plan","operator":"is","values":[{"type":"string","value":"pro"}]}]),
    );
    assert!(error(missing_group, "virtual-events").contains("group_type"));
    valid(event(json!([])), "virtual-events");
    assert!(
        error(
            json!({"definition":{"matchers":[]},"rows":{}}),
            "virtual-events"
        )
        .contains("matcher")
    );
    assert!(
        error(
            json!({"definition":{"matchers":[{"event":"virtual:x"}]},"rows":{}}),
            "virtual-events"
        )
        .contains("virtual:")
    );
    assert!(error(json!({"definition":{"matchers":[{"event":"click"}]},"rows":{"k":{"type":"string","value":"v"}}}), "virtual-events").contains("rows"));
}

#[test]
fn lookup_rows_are_typed() {
    let table = |rows: Value| json!({"definition":{"source":{"source":"person","key":"country"},"value_type":"string"},"rows":rows});
    valid(table(json!({})), "lookup-tables");
    assert!(
        error(
            table(json!({"US":{"type":"number","value":1}})),
            "lookup-tables"
        )
        .contains("number")
    );
    assert!(
        error(
            table(json!({"":{"type":"string","value":"x"}})),
            "lookup-tables"
        )
        .contains("empty")
    );
    assert!(serde_json::from_value::<DefinitionInput>(table(json!({"US":"untyped"}))).is_err());
}

#[test]
fn documents_round_trip_as_typed_json() {
    let input = parse(json!({
        "definition": {"source": {"source": "group", "group_type": "account", "key": "plan"}, "value_type": "bool"},
        "rows": {"enterprise": {"type": "bool", "value": true}}
    }));
    let stored = serde_json::to_value(&input).unwrap();
    assert_eq!(
        stored,
        json!({
            "definition": {"source": {"source": "group", "group_type": "account", "key": "plan"}, "value_type": "bool"},
            "rows": {"enterprise": {"type": "bool", "value": true}}
        })
    );
}

#[test]
fn an_owner_claim_is_three_valued_and_absent_stays_absent() {
    let document = json!({
        "definition": {"source": {"source": "group", "group_type": "account", "key": "plan"}, "value_type": "bool"},
        "rows": {}
    });

    // Absent keeps the stored owner and must not come back as an explicit release.
    let absent = parse(document.clone());
    assert_eq!(absent.managed_by, None);
    let stored = serde_json::to_value(&absent).unwrap();
    assert!(stored.get("managed_by").is_none(), "{stored}");
    assert_eq!(stored, document);

    // `null` is a release and survives a round trip as one.
    let mut release = document.clone();
    release["managed_by"] = Value::Null;
    let released = parse(release.clone());
    assert_eq!(released.managed_by, Some(None));
    assert_eq!(serde_json::to_value(&released).unwrap(), release);

    // A string is a claim.
    let mut claim = document;
    claim["managed_by"] = json!("opentofu");
    let claimed = parse(claim.clone());
    assert_eq!(claimed.managed_by, Some(Some("opentofu".to_owned())));
    assert_eq!(serde_json::to_value(&claimed).unwrap(), claim);
}

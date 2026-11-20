//! Access policy document validation (spec §10, §11).

use serde_json::json;
use turmeric_query::{KeySelector, PolicyDocument, PolicyError};

fn valid() -> serde_json::Value {
    json!({
        "version": 1,
        "hidden_columns": ["events.release", "events.trace_id"],
        "hidden_keys": [
            "event.email",
            "event.foo.bar",
            "person.$set.email"
        ],
        "data_view": [
            {
                "source": "event",
                "key": "environment",
                "operator": "is",
                "values": [{"type": "string", "value": "production"}]
            },
            {
                "source": "person",
                "key": "plan",
                "operator": "is_not_set"
            }
        ]
    })
}

#[test]
fn a_valid_document_round_trips_with_namespaced_selectors() {
    let parsed = PolicyDocument::parse_value(valid()).expect("valid policy");
    assert_eq!(
        parsed
            .hidden_columns
            .iter()
            .map(|column| column.as_str())
            .collect::<Vec<_>>(),
        ["events.release", "events.trace_id"]
    );
    assert_eq!(parsed.hidden_keys[0], KeySelector::Event("email".into()));
    assert_eq!(parsed.hidden_keys[1], KeySelector::Event("foo.bar".into()));
    assert_eq!(
        parsed.hidden_keys[2],
        KeySelector::Person("$set.email".into())
    );
    assert_eq!(parsed.data_view.len(), 2);
    assert_eq!(parsed.data_view[0].key, "environment");
    assert_eq!(parsed.data_view[1].operator.as_str(), "is_not_set");

    let encoded = serde_json::to_string(&parsed).expect("serializes");
    let reparsed = PolicyDocument::parse(encoded.as_bytes()).expect("reparses");
    assert_eq!(reparsed, parsed);
}

#[test]
fn an_unknown_document_version_is_rejected_with_both_versions() {
    let mut document = valid();
    document["version"] = json!(2);
    assert_eq!(
        PolicyDocument::parse_value(document),
        Err(PolicyError::Version {
            found: 2,
            expected: 1
        })
    );
}

#[test]
fn unknown_document_and_filter_fields_are_rejected_not_ignored() {
    let mut unknown = valid();
    unknown["sql"] = json!("SELECT *");
    assert!(matches!(
        PolicyDocument::parse_value(unknown),
        Err(PolicyError::Json(_))
    ));

    let mut unknown_filter = valid();
    unknown_filter["data_view"][0]["sql"] = json!("1 = 1");
    assert!(matches!(
        PolicyDocument::parse_value(unknown_filter),
        Err(PolicyError::Json(_))
    ));
}

#[test]
fn unknown_column_namespaces_and_names_are_rejected() {
    for selector in [
        "sessions.session_id",
        "events.project_id",
        "release",
        "events.not_a_column",
    ] {
        let mut document = valid();
        document["hidden_columns"] = json!([selector]);
        assert!(
            matches!(
                PolicyDocument::parse_value(document),
                Err(PolicyError::Json(_))
            ),
            "{selector} must be rejected"
        );
    }
}

#[test]
fn unknown_key_namespaces_and_empty_keys_are_rejected() {
    for selector in ["email", "properties.email"] {
        let mut document = valid();
        document["hidden_keys"] = json!([selector]);
        assert!(
            matches!(
                PolicyDocument::parse_value(document),
                Err(PolicyError::Json(_))
            ),
            "{selector:?} must be rejected as an unknown namespace"
        );
    }
    for selector in [
        "event.",
        "event.a\0b",
        "event.a\nb",
        "event.a\tb",
        "event.a\u{0007}b",
    ] {
        let mut document = valid();
        document["hidden_keys"] = json!([selector]);
        assert!(
            matches!(
                PolicyDocument::parse_value(document),
                Err(PolicyError::Invalid { .. })
            ),
            "{selector:?} must be rejected as an invalid key"
        );
    }
}

#[test]
fn the_group_namespace_is_reserved_and_explicitly_unsupported() {
    let mut document = valid();
    document["hidden_keys"] = json!(["group.team.plan"]);
    let error = PolicyDocument::parse_value(document).expect_err("no group store");
    assert!(
        matches!(&error, PolicyError::Unsupported { feature } if feature.contains("group")),
        "{error}"
    );

    let mut predicate = valid();
    predicate["data_view"] = json!([{
        "source": "group",
        "group_type": "team",
        "key": "plan",
        "operator": "is",
        "values": [{"type": "string", "value": "enterprise"}]
    }]);
    let error = PolicyDocument::parse_value(predicate).expect_err("no group store");
    assert!(
        matches!(&error, PolicyError::Unsupported { feature } if feature.contains("group")),
        "{error}"
    );
}

#[test]
fn derived_properties_cannot_be_used_in_policies() {
    let mut hidden = valid();
    hidden["hidden_keys"] = json!(["event.derived:country"]);
    assert!(matches!(
        PolicyDocument::parse_value(hidden),
        Err(PolicyError::Unsupported { .. })
    ));

    let mut predicate = valid();
    predicate["data_view"] = json!([{
        "source": "event",
        "key": "derived:country",
        "operator": "is",
        "values": [{"type": "string", "value": "US"}]
    }]);
    assert!(matches!(
        PolicyDocument::parse_value(predicate),
        Err(PolicyError::Unsupported { .. })
    ));
}

#[test]
fn group_type_on_event_or_person_filters_is_rejected() {
    let mut document = valid();
    document["data_view"] = json!([{
        "source": "person",
        "group_type": "team",
        "key": "plan",
        "operator": "is",
        "values": [{"type": "string", "value": "enterprise"}]
    }]);
    assert!(matches!(
        PolicyDocument::parse_value(document),
        Err(PolicyError::Invalid { .. })
    ));
}

#[test]
fn duplicate_and_excessive_selectors_are_rejected() {
    let mut duplicate_column = valid();
    duplicate_column["hidden_columns"] = json!(["events.release", "events.release"]);
    assert!(matches!(
        PolicyDocument::parse_value(duplicate_column),
        Err(PolicyError::Invalid { .. })
    ));

    let mut duplicate_key = valid();
    duplicate_key["hidden_keys"] = json!(["event.email", "event.email"]);
    assert!(matches!(
        PolicyDocument::parse_value(duplicate_key),
        Err(PolicyError::Invalid { .. })
    ));

    let mut too_many = valid();
    too_many["hidden_keys"] = json!(
        (0..turmeric_query::MAX_POLICY_SELECTORS + 1)
            .map(|index| format!("event.key{index}"))
            .collect::<Vec<_>>()
    );
    assert!(matches!(
        PolicyDocument::parse_value(too_many),
        Err(PolicyError::Invalid { .. })
    ));
}

#[test]
fn typed_filter_rules_are_the_insight_rules() {
    let mut wrong_operator = valid();
    wrong_operator["data_view"] = json!([{
        "source": "event",
        "key": "count",
        "operator": "contains",
        "values": [{"type": "number", "value": 3}]
    }]);
    assert!(matches!(
        PolicyDocument::parse_value(wrong_operator),
        Err(PolicyError::Filter(_))
    ));

    let mut missing_value = valid();
    missing_value["data_view"] = json!([{
        "source": "event",
        "key": "environment",
        "operator": "is"
    }]);
    assert!(matches!(
        PolicyDocument::parse_value(missing_value),
        Err(PolicyError::Filter(_))
    ));

    let mut presence_with_value = valid();
    presence_with_value["data_view"] = json!([{
        "source": "event",
        "key": "environment",
        "operator": "is_set",
        "values": [{"type": "string", "value": "production"}]
    }]);
    assert!(matches!(
        PolicyDocument::parse_value(presence_with_value),
        Err(PolicyError::Filter(_))
    ));
}

#[test]
fn selectors_keep_dotted_keys_and_display_their_namespace() {
    let event: KeySelector = "event.$set.email".parse().expect("event key");
    assert_eq!(event.to_string(), "event.$set.email");
    assert_eq!(event.key(), "$set.email");
    let person: KeySelector = "person.$set.email".parse().expect("person key");
    assert_eq!(person.to_string(), "person.$set.email");
    let group: KeySelector = "group.team.plan".parse().expect("reserved group key");
    assert_eq!(group.to_string(), "group.team.plan");
}

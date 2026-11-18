use std::collections::BTreeMap;

use serde_json::Value;
use turmeric_protocol::redact::{header_denied, redact_headers, redact_text, redact_url};

fn load_vectors() -> Value {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/redaction-vectors.json"
    );
    let text = std::fs::read_to_string(path).expect("read spec/redaction-vectors.json");
    serde_json::from_str(&text).expect("parse spec/redaction-vectors.json")
}

fn check(kind: &str, f: fn(&str) -> String, cases: &[Value]) {
    for case in cases {
        let input = case["input"].as_str().expect("input");
        let output = case["output"].as_str().expect("output");
        assert_eq!(f(input), output, "{kind}: wrong output for {input:?}");
        assert_eq!(f(output), output, "{kind}: not idempotent for {input:?}");
    }
}

#[test]
fn text_vectors_match_and_are_idempotent() {
    let doc = load_vectors();
    check("text", redact_text, doc["text"].as_array().expect("text"));
}

#[test]
fn url_vectors_match_and_are_idempotent() {
    let doc = load_vectors();
    check("url", redact_url, doc["url"].as_array().expect("url"));
}

#[test]
fn header_vectors_replace_denied_values_and_keep_the_rest() {
    let doc = load_vectors();
    for case in doc["headers"].as_array().expect("headers") {
        let input = map_of(&case["input"]);
        let output = map_of(&case["output"]);
        assert_eq!(redact_headers(&input), output, "{input:?}");
        assert_eq!(
            redact_headers(&output),
            output,
            "not idempotent: {output:?}"
        );
    }
}

#[test]
fn body_vectors_use_the_text_floor() {
    let doc = load_vectors();
    for case in doc["body"].as_array().expect("body") {
        match &case["input"] {
            Value::Null => assert!(case["output"].is_null()),
            Value::String(input) => {
                let output = case["output"].as_str().expect("output");
                assert_eq!(redact_text(input), output, "{input:?}");
                assert_eq!(redact_text(output), output, "not idempotent: {input:?}");
            }
            other => panic!("body input must be a string or null, got {other}"),
        }
    }
}

#[test]
fn the_header_floor_matches_names_not_values() {
    for denied in [
        "Authorization",
        "COOKIE",
        "Set-Cookie",
        "Proxy-Authorization",
        "X-Api-Key",
        "x-access-token",
        "Client-Secret",
        "X-Session-Id",
    ] {
        assert!(header_denied(denied), "{denied}");
    }
    for kept in ["Content-Type", "Accept", "x-request-id", "X-Trace-Id"] {
        assert!(!header_denied(kept), "{kept}");
    }
}

/// The CARD rule matches one greedy digit-group candidate, and the Luhn check
/// used to validate only that whole candidate. A PAN beside another digit
/// group therefore failed the check and passed through unchanged.
#[test]
fn a_card_beside_another_digit_group_is_redacted() {
    for input in ["4111 1111 1111 1111 12/25", "cvv 123 4111 1111 1111 1111"] {
        let output = redact_text(input);
        assert!(!output.contains("4111"), "{input:?} -> {output:?}");
        assert!(!output.contains("1111 1111"), "{input:?} -> {output:?}");
    }
}

/// Every card in one separator-connected run is redacted, not only the first.
#[test]
fn every_card_in_a_run_is_redacted() {
    for input in [
        "4111 1111 1111 1111 5500 0000 0000 0004",
        "4111 1111 1111 1111, 5500 0000 0000 0004",
    ] {
        let output = redact_text(input);
        assert!(!output.contains("4111"), "{input:?} -> {output:?}");
        assert!(!output.contains("5500"), "{input:?} -> {output:?}");
    }
}

/// A leading digit group can itself form a Luhn-valid 16 digit window that
/// swallows the start of the real PAN. The old walk redacted that window and
/// left the PAN's remaining 12 digits. Every overlapping window is one
/// number here, so the union is redacted.
#[test]
fn overlapping_card_windows_are_merged() {
    assert_eq!(
        redact_text("111111111111+4111 1111 1111 1111"),
        "[REDACTED:card]"
    );
}

/// The text floor matched literal `@` and space-separated digit groups, so a
/// form-encoded login or checkout body kept its email or card number.
#[test]
fn form_encoded_contacts_are_redacted() {
    for input in [
        "email=alice%40example.com",
        "card=4111+1111+1111+1111",
        "card=4111%201111%201111%201111",
        "pan%204111%201111%201111%201111",
    ] {
        let output = redact_text(input);
        assert!(!output.contains("alice"), "{input:?} -> {output:?}");
        assert!(!output.contains("4111"), "{input:?} -> {output:?}");
    }
}

fn map_of(value: &Value) -> BTreeMap<String, String> {
    value
        .as_object()
        .expect("header map")
        .iter()
        .map(|(key, value)| {
            (
                key.clone(),
                value.as_str().expect("header value").to_owned(),
            )
        })
        .collect()
}

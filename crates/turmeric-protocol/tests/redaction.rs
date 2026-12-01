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

#[test]
fn an_opaque_url_and_header_stay_linear() {
    let filler = "a".repeat(80_000);
    let url = format!("https://app.example/search?q={filler}&code=secret&page=2");
    let redacted = redact_url(&url);
    assert!(
        redacted.contains("code=[REDACTED:oauth]&page=2"),
        "{redacted}"
    );
    assert_eq!(redact_url(&redacted), redacted);
    let mut headers = BTreeMap::new();
    headers.insert("X-Debug".to_owned(), format!("{filler}%40"));
    let once = redact_headers(&headers);
    assert_eq!(redact_headers(&once), once);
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

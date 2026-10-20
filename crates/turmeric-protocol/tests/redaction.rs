use serde_json::Value;
use turmeric_protocol::redact::{redact_text, redact_url};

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

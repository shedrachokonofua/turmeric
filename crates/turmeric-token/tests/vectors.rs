use std::collections::BTreeMap;

use serde_json::Value;
use turmeric_token::{Claims, TokenError, decode_key, verify};

fn load_vectors() -> Value {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/token-vectors.json");
    let text = std::fs::read_to_string(path).expect("read spec/token-vectors.json");
    serde_json::from_str(&text).expect("parse spec/token-vectors.json")
}

fn keys_from(doc: &Value) -> BTreeMap<String, Vec<u8>> {
    doc["keys"]
        .as_object()
        .expect("keys object")
        .iter()
        .map(|(kid, b64)| {
            let key = decode_key(b64.as_str().expect("key string")).expect("vector key decodes");
            (kid.clone(), key)
        })
        .collect()
}

fn outcome(err: TokenError) -> &'static str {
    match err {
        TokenError::Malformed => "malformed",
        TokenError::UnknownKid => "unknown_kid",
        TokenError::BadSignature => "bad_signature",
        TokenError::Expired => "expired",
        TokenError::NotYetValid => "not_yet_valid",
        TokenError::OriginMismatch => "origin_mismatch",
    }
}

#[test]
fn every_vector_case_matches_expected_outcome() {
    let doc = load_vectors();
    let now = doc["now"].as_i64().expect("now");
    let keys = keys_from(&doc);
    let lookup = |kid: &str| keys.get(kid).cloned();

    for case in doc["cases"].as_array().expect("cases") {
        let name = case["name"].as_str().expect("name");
        let token = case["token"].as_str().expect("token");
        let origin = case["origin"].as_str().expect("origin");
        let expect = case["expect"].as_str().expect("expect");

        let result = verify(token, &lookup, now, Some(origin));
        match expect {
            "ok" => {
                let claims: Claims =
                    result.unwrap_or_else(|e| panic!("{name}: expected ok, got {e:?}"));
                let want: Claims = serde_json::from_value(case["claims"].clone())
                    .unwrap_or_else(|e| panic!("{name}: claims do not parse: {e}"));
                assert_eq!(claims, want, "{name}: claims differ");
            }
            other => {
                let err = result
                    .err()
                    .unwrap_or_else(|| panic!("{name}: expected {other}, got ok"));
                assert_eq!(outcome(err), other, "{name}: wrong error");
            }
        }
    }
}

#[test]
fn vectors_cover_every_outcome_and_a_user_claim() {
    let doc = load_vectors();
    let cases = doc["cases"].as_array().expect("cases");
    let expects: Vec<&str> = cases
        .iter()
        .map(|c| c["expect"].as_str().expect("expect"))
        .collect();
    for want in [
        "ok",
        "malformed",
        "unknown_kid",
        "bad_signature",
        "expired",
        "not_yet_valid",
        "origin_mismatch",
    ] {
        assert!(expects.contains(&want), "no vector for outcome {want}");
    }
    assert!(
        cases.iter().any(|c| c["claims"]["user"].is_string()),
        "no ok vector carries a user claim"
    );
}

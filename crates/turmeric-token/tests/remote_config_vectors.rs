use std::collections::BTreeMap;

use base64::{Engine, prelude::BASE64_URL_SAFE_NO_PAD};
use serde_json::{Value, json};
use turmeric_token::{
    decode_key,
    remote_config::{RemoteConfigClaims, RemoteConfigError, sign, verify},
};

fn vectors() -> Value {
    serde_json::from_str(include_str!("../../../spec/remote-config-vectors.json")).unwrap()
}

#[test]
fn every_vector_matches() {
    let vectors = vectors();
    let keys: BTreeMap<_, _> = vectors["keys"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(kid, key)| (kid.clone(), decode_key(key.as_str().unwrap()).unwrap()))
        .collect();
    let lookup = |kid: &str| keys.get(kid).cloned();
    let mut outcomes = Vec::new();
    for case in vectors["cases"].as_array().unwrap() {
        let result = verify(
            case["doc"].as_str().unwrap(),
            &lookup,
            vectors["project"].as_str().unwrap(),
        );
        let outcome = match result {
            Ok(claims) => {
                assert_eq!(
                    serde_json::to_value(claims).unwrap(),
                    case["claims"],
                    "{}",
                    case["name"]
                );
                "ok"
            }
            Err(RemoteConfigError::Malformed) => "malformed",
            Err(RemoteConfigError::UnknownKid) => "unknown_kid",
            Err(RemoteConfigError::BadSignature) => "bad_signature",
            Err(RemoteConfigError::ProjectMismatch) => "project_mismatch",
        };
        assert_eq!(outcome, case["expect"], "{}", case["name"]);
        outcomes.push(outcome);
    }
    for outcome in [
        "ok",
        "malformed",
        "unknown_kid",
        "bad_signature",
        "project_mismatch",
    ] {
        assert!(outcomes.contains(&outcome), "missing {outcome}");
    }
    let claims: RemoteConfigClaims =
        serde_json::from_value(vectors["cases"][0]["claims"].clone()).unwrap();
    assert_eq!(sign(&claims, &keys["k1"]), vectors["cases"][0]["doc"]);
}

#[test]
fn published_examples_are_consistent() {
    let edge: Value =
        serde_json::from_str(include_str!("../../../spec/examples/edge-config.json")).unwrap();
    let sdk: Value =
        serde_json::from_str(include_str!("../../../spec/examples/sdk-config.json")).unwrap();
    let key = decode_key(edge["signing_key"]["key"].as_str().unwrap()).unwrap();
    let lookup =
        |kid: &str| (kid == edge["signing_key"]["kid"].as_str().unwrap()).then(|| key.clone());
    let remote = verify(
        edge["remote_config"].as_str().unwrap(),
        &lookup,
        edge["project"].as_str().unwrap(),
    )
    .unwrap();
    let mut config = remote.config;
    config["version"] = json!(remote.version);
    assert_eq!(config, sdk["remote_config"]);
    let token =
        turmeric_token::verify(sdk["token"].as_str().unwrap(), &lookup, remote.iat, None).unwrap();
    assert_eq!(token.project, remote.project);
    assert_eq!(token.session_id, sdk["session_id"]);
}

#[test]
#[ignore = "explicit fixture regeneration with the Rust reference"]
fn generate_vectors() {
    let key: Vec<u8> = (0..32).collect();
    let claims = RemoteConfigClaims {
        kid: "k1".into(),
        project: "dev".into(),
        version: 1,
        iat: 1_700_000_000,
        config: json!({"autocapture":true,"canvas":false,"console":true,"errors":true,"flush_interval_ms":1000,"frustration":true,"mask_all_text":false,"navigation":true,"network":true,"network_bodies":true,"profiling":false,"replay":true,"sample_rate":0.5,"vitals":true}),
    };
    let mut cases =
        vec![json!({"name":"active_key","doc":sign(&claims,&key),"expect":"ok","claims":claims})];
    for (name, kid, project, expect) in [
        ("unknown_key", "missing", "dev", "unknown_kid"),
        ("wrong_project", "k1", "other", "project_mismatch"),
    ] {
        let mut changed = claims.clone();
        changed.kid = kid.into();
        changed.project = project.into();
        cases.push(json!({"name":name,"doc":sign(&changed,&key),"expect":expect}));
    }
    cases.push(json!({"name":"wrong_mac","doc":sign(&claims,&[42;32]),"expect":"bad_signature"}));
    for (name, doc) in [
        ("wrong_prefix", "tmt1.e30.AA"),
        ("invalid_base64", "tmc1.!.AA"),
        ("missing_signature", "tmc1.e30."),
        ("missing_claims", "tmc1.e30.AA"),
        ("extra_dot", "tmc1.e30.extra.AA"),
    ] {
        cases.push(json!({"name":name,"doc":doc,"expect":"malformed"}));
    }
    // Non-canonical whitespace/order must verify over received bytes, not reserialization.
    let payload = BASE64_URL_SAFE_NO_PAD.encode(format!(" {{\"config\":{},\"iat\":1700000000,\"version\":1,\"project\":\"dev\",\"kid\":\"k1\",\"future\":true}} ", claims.config));
    use hmac::{Hmac, KeyInit, Mac};
    let input = format!("tmc1.{payload}");
    let mut mac = Hmac::<sha2::Sha256>::new_from_slice(&key).unwrap();
    mac.update(input.as_bytes());
    let doc = format!(
        "{input}.{}",
        BASE64_URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
    );
    cases.push(
        json!({"name":"received_bytes_additive_claim","doc":doc,"expect":"ok","claims":claims}),
    );
    let vectors =
        json!({"keys":{"k1":BASE64_URL_SAFE_NO_PAD.encode(key)},"project":"dev","cases":cases});
    std::fs::write(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../spec/remote-config-vectors.json"
        ),
        format!("{}\n", serde_json::to_string_pretty(&vectors).unwrap()),
    )
    .unwrap();
}

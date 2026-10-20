use base64::Engine;
use base64::prelude::BASE64_URL_SAFE_NO_PAD;
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use turmeric_token::{Claims, TokenError, decode_key, mint, verify};

const KEY: &[u8] = &[7u8; 32];
const NOW: i64 = 1_792_454_400;

fn claims() -> Claims {
    Claims {
        kid: "k1".into(),
        project: "dev".into(),
        origin: "http://127.0.0.1:4173".into(),
        session_id: "s1".into(),
        user: None,
        iat: NOW - 10,
        exp: NOW + 3600,
    }
}

fn keys(kid: &str) -> Option<Vec<u8>> {
    (kid == "k1").then(|| KEY.to_vec())
}

#[test]
fn minted_token_verifies_back_to_the_same_claims() {
    let mut with_user = claims();
    with_user.user = Some("ada@example.com".into());
    for original in [claims(), with_user] {
        let token = mint(&original, KEY);
        let verified = verify(&token, &keys, NOW, Some(&original.origin)).expect("verifies");
        assert_eq!(verified, original);
    }
}

#[test]
fn mac_is_checked_over_the_received_payload_bytes() {
    let reordered = format!(
        r#"{{"exp":{},"iat":{},"origin":"http://127.0.0.1:4173","project":"dev","session_id":"s1","kid":"k1"}}"#,
        NOW + 3600,
        NOW - 10
    );
    let payload = BASE64_URL_SAFE_NO_PAD.encode(reordered);
    let signing_input = format!("tmt1.{payload}");
    let mut mac = Hmac::<Sha256>::new_from_slice(KEY).expect("key");
    mac.update(signing_input.as_bytes());
    let sig = BASE64_URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
    let token = format!("{signing_input}.{sig}");

    let verified = verify(&token, &keys, NOW, None).expect("MAC over received bytes verifies");
    assert_eq!(verified, claims());
}

#[test]
fn expiry_at_the_integer_limit_verifies_without_overflow() {
    let mut far = claims();
    far.exp = i64::MAX;
    let token = mint(&far, KEY);
    assert_eq!(verify(&token, &keys, NOW, None), Ok(far));
}

#[test]
fn token_signed_with_a_different_key_is_rejected() {
    let token = mint(&claims(), &[9u8; 32]);
    assert_eq!(
        verify(&token, &keys, NOW, None),
        Err(TokenError::BadSignature)
    );
}

#[test]
fn decode_key_requires_at_least_32_bytes() {
    let short = BASE64_URL_SAFE_NO_PAD.encode([1u8; 31]);
    let exact = BASE64_URL_SAFE_NO_PAD.encode([1u8; 32]);
    assert_eq!(decode_key(&short), Err(TokenError::Malformed));
    assert_eq!(decode_key(&exact).expect("32 bytes").len(), 32);
}

#[test]
fn decode_key_rejects_non_base64url_input() {
    assert_eq!(decode_key("not base64!"), Err(TokenError::Malformed));
}

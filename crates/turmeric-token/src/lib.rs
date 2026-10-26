//! HMAC-SHA256 ingest tokens: `tmt1.<payload>.<sig>`.
//!
//! The payload is base64url (no padding) over compact JSON claims. The MAC is
//! computed over the ASCII bytes `tmt1.` + payload and verified over the bytes
//! as received, never re-serialized, so verification does not depend on JSON
//! key order or whitespace. See `spec/token.md` for the format and the
//! verification order.

use base64::Engine;
use base64::prelude::BASE64_URL_SAFE_NO_PAD;
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use thiserror::Error;

pub mod remote_config;

const PREFIX: &str = "tmt1";
const LEEWAY_SECS: i64 = 60;
const MIN_KEY_LEN: usize = 32;

/// Claims carried in a token. `session_id` is covered by the MAC; M2 ingest
/// enforces equality with every event session in a batch. See `spec/edge.md`
/// for renewal and session rotation, including cookieless sessions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Claims {
    pub kid: String,
    pub project: String,
    pub origin: String,
    pub session_id: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub user: Option<String>,
    pub iat: i64,
    pub exp: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum TokenError {
    #[error("token is malformed")]
    Malformed,
    #[error("unknown signing key id")]
    UnknownKid,
    #[error("token signature does not match")]
    BadSignature,
    #[error("token has expired")]
    Expired,
    #[error("token is not yet valid")]
    NotYetValid,
    #[error("token origin is not allowed")]
    OriginMismatch,
}

/// Mints a token signed with `key`. The caller chooses the key that `claims.kid`
/// names; `mint` does not check that pairing.
pub fn mint(claims: &Claims, key: &[u8]) -> String {
    let json = serde_json::to_vec(claims).expect("claims serialize to JSON");
    let payload = BASE64_URL_SAFE_NO_PAD.encode(json);
    let signing_input = format!("{PREFIX}.{payload}");
    let sig = BASE64_URL_SAFE_NO_PAD.encode(mac(key, signing_input.as_bytes()));
    format!("{signing_input}.{sig}")
}

/// Unauthenticated routing inputs only. Never use these claims as identity;
/// callers must still verify the original token against the resolved key ring.
pub fn unverified_claims(token: &str) -> Result<Claims, TokenError> {
    let (_, payload, _) = split(token)?;
    let payload = BASE64_URL_SAFE_NO_PAD
        .decode(payload)
        .map_err(|_| TokenError::Malformed)?;
    serde_json::from_slice(&payload).map_err(|_| TokenError::Malformed)
}

/// Verifies `token` in the order parse, kid lookup, MAC, time, origin. Each
/// step runs only after the previous one passes, so an unauthenticated token
/// never reaches the time or origin checks.
pub fn verify(
    token: &str,
    keys: &dyn Fn(&str) -> Option<Vec<u8>>,
    now_unix: i64,
    expected_origin: Option<&str>,
) -> Result<Claims, TokenError> {
    let (signing_input, payload_b64, sig_b64) = split(token)?;
    let payload = BASE64_URL_SAFE_NO_PAD
        .decode(payload_b64)
        .map_err(|_| TokenError::Malformed)?;
    let sig = BASE64_URL_SAFE_NO_PAD
        .decode(sig_b64)
        .map_err(|_| TokenError::Malformed)?;
    let claims: Claims = serde_json::from_slice(&payload).map_err(|_| TokenError::Malformed)?;

    let key = keys(&claims.kid).ok_or(TokenError::UnknownKid)?;
    verify_mac(&key, signing_input.as_bytes(), &sig)?;

    check_time(&claims, now_unix)?;
    if expected_origin.is_some_and(|origin| origin != claims.origin) {
        return Err(TokenError::OriginMismatch);
    }
    Ok(claims)
}

/// Decodes a base64url signing key and rejects keys shorter than 32 bytes.
pub fn decode_key(b64url: &str) -> Result<Vec<u8>, TokenError> {
    let key = BASE64_URL_SAFE_NO_PAD
        .decode(b64url)
        .map_err(|_| TokenError::Malformed)?;
    if key.len() < MIN_KEY_LEN {
        return Err(TokenError::Malformed);
    }
    Ok(key)
}

fn split(token: &str) -> Result<(&str, &str, &str), TokenError> {
    let (signing_input, sig) = token.rsplit_once('.').ok_or(TokenError::Malformed)?;
    let (prefix, payload) = signing_input.split_once('.').ok_or(TokenError::Malformed)?;
    if prefix != PREFIX || payload.is_empty() || sig.is_empty() {
        return Err(TokenError::Malformed);
    }
    Ok((signing_input, payload, sig))
}

fn mac(key: &[u8], message: &[u8]) -> Vec<u8> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(message);
    mac.finalize().into_bytes().to_vec()
}

fn verify_mac(key: &[u8], message: &[u8], sig: &[u8]) -> Result<(), TokenError> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(message);
    mac.verify_slice(sig).map_err(|_| TokenError::BadSignature)
}

fn check_time(claims: &Claims, now_unix: i64) -> Result<(), TokenError> {
    if claims.exp.saturating_add(LEEWAY_SECS) < now_unix {
        return Err(TokenError::Expired);
    }
    if claims.iat.saturating_sub(LEEWAY_SECS) > now_unix {
        return Err(TokenError::NotYetValid);
    }
    Ok(())
}

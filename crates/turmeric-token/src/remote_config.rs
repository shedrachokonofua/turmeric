//! Signed cross-language remote configuration; see `spec/edge.md`.

use base64::Engine;
use base64::prelude::BASE64_URL_SAFE_NO_PAD;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{mac, verify_mac};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RemoteConfigClaims {
    pub kid: String,
    pub project: String,
    pub version: u32,
    pub iat: i64,
    pub config: serde_json::Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum RemoteConfigError {
    #[error("remote config is malformed")]
    Malformed,
    #[error("unknown signing key id")]
    UnknownKid,
    #[error("remote config signature does not match")]
    BadSignature,
    #[error("remote config project does not match")]
    ProjectMismatch,
}

/// Signs compact claims with the key named by `kid`; the caller owns that pairing.
pub fn sign(claims: &RemoteConfigClaims, key: &[u8]) -> String {
    let json = serde_json::to_vec(claims).expect("claims serialize to JSON");
    let payload = BASE64_URL_SAFE_NO_PAD.encode(json);
    let input = format!("tmc1.{payload}");
    let signature = BASE64_URL_SAFE_NO_PAD.encode(mac(key, input.as_bytes()));
    format!("{input}.{signature}")
}

/// Checks parsing, key lookup, the MAC over received bytes, then project equality.
/// Additive claims are ignored; this does not enforce a configuration policy.
pub fn verify(
    doc: &str,
    keys: &dyn Fn(&str) -> Option<Vec<u8>>,
    expected_project: &str,
) -> Result<RemoteConfigClaims, RemoteConfigError> {
    use RemoteConfigError::*;
    let (input, signature) = doc.rsplit_once('.').ok_or(Malformed)?;
    let payload = input.strip_prefix("tmc1.").ok_or(Malformed)?;
    if payload.is_empty() || signature.is_empty() {
        return Err(Malformed);
    }
    let payload = BASE64_URL_SAFE_NO_PAD
        .decode(payload)
        .map_err(|_| Malformed)?;
    let signature = BASE64_URL_SAFE_NO_PAD
        .decode(signature)
        .map_err(|_| Malformed)?;
    let claims: RemoteConfigClaims = serde_json::from_slice(&payload).map_err(|_| Malformed)?;
    let key = keys(&claims.kid).ok_or(UnknownKid)?;
    verify_mac(&key, input.as_bytes(), &signature).map_err(|_| BadSignature)?;
    if claims.project != expected_project {
        return Err(ProjectMismatch);
    }
    Ok(claims)
}

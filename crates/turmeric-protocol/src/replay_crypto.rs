//! Per-session envelope encryption for replay chunks (spec §17, `spec/replay.md`).
//!
//! A session DEK is 32 random bytes. It is wrapped under a project KEK
//! (`kid || nonce || AES-256-GCM(KEK, dek)`) and stored beside the chunks. A
//! chunk is `nonce || AES-256-GCM(DEK, json)` with the object key as AAD, so a
//! ciphertext copied to another key does not decrypt.
//!
//! Deleting the wrapped DEK is the immediate delete. The wrap format carries
//! the `kid`, so a rotated-out KEK still unwraps the DEKs it produced.

use aes_gcm::aead::{Aead, Generate, Key, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce};

fn cipher(key: &[u8; DEK_LEN]) -> Aes256Gcm {
    Aes256Gcm::new(&Key::<Aes256Gcm>::from(*key))
}

/// AES-256-GCM nonce length.
pub const NONCE_LEN: usize = 12;
/// Wrapped and unwrapped DEK length.
pub const DEK_LEN: usize = 32;
/// Authentication tag appended by AES-GCM.
const TAG_LEN: usize = 16;

/// A project key-encryption key. `kid` is stored with every wrap it produces.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Kek {
    pub kid: String,
    pub key: [u8; DEK_LEN],
}

/// Why a wrap or a chunk could not be sealed or opened.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CryptoError {
    /// The blob is shorter than a nonce plus a tag, or its `kid` does not fit.
    #[error("replay ciphertext is truncated or malformed")]
    Malformed,
    /// The MAC failed, or the RNG could not fill a nonce.
    #[error("replay ciphertext failed authentication")]
    Authentication,
    /// `kid` on the wrap names no configured KEK.
    #[error("replay wrap names unknown kek {0:?}")]
    UnknownKid(String),
}

/// `kid || nonce || ciphertext || tag`, with `kid` as a u8 length and its UTF-8
/// bytes. A `kid` longer than 255 bytes cannot be wrapped.
pub fn wrap_dek(kek: &Kek, dek: &[u8; DEK_LEN]) -> Result<Vec<u8>, CryptoError> {
    let kid = kek.kid.as_bytes();
    if kid.len() > u8::MAX as usize {
        return Err(CryptoError::Malformed);
    }
    let nonce = random_nonce()?;
    let cipher = cipher(&kek.key);
    let sealed = cipher
        .encrypt(&Nonce::from(nonce), dek.as_slice())
        .map_err(|_| CryptoError::Authentication)?;
    let mut out = Vec::with_capacity(1 + kid.len() + NONCE_LEN + sealed.len());
    out.push(u8::try_from(kid.len()).unwrap_or(u8::MAX));
    out.extend_from_slice(kid);
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&sealed);
    Ok(out)
}

/// Unwraps a DEK. `lookup` resolves the `kid` embedded in the wrap; `None` is
/// [`CryptoError::UnknownKid`].
pub fn unwrap_dek(
    wrap: &[u8],
    lookup: &dyn Fn(&str) -> Option<[u8; DEK_LEN]>,
) -> Result<[u8; DEK_LEN], CryptoError> {
    let (kid, rest) = split_kid(wrap)?;
    let key = lookup(kid).ok_or_else(|| CryptoError::UnknownKid(kid.to_owned()))?;
    let plain = open(&key, rest, b"")?;
    if plain.len() != DEK_LEN {
        return Err(CryptoError::Malformed);
    }
    let mut dek = [0u8; DEK_LEN];
    dek.copy_from_slice(&plain);
    Ok(dek)
}

/// `nonce || ciphertext || tag` over `plaintext`, bound to `aad` (the object key).
pub fn seal(dek: &[u8; DEK_LEN], plaintext: &[u8], aad: &[u8]) -> Result<Vec<u8>, CryptoError> {
    let nonce = random_nonce()?;
    let cipher = cipher(dek);
    let sealed = cipher
        .encrypt(
            &Nonce::from(nonce),
            Payload {
                msg: plaintext,
                aad,
            },
        )
        .map_err(|_| CryptoError::Authentication)?;
    let mut out = Vec::with_capacity(NONCE_LEN + sealed.len());
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&sealed);
    Ok(out)
}

/// Opens a chunk sealed by [`seal`]. The wrong DEK, or a different `aad` than
/// the one used to seal, is [`CryptoError::Authentication`].
pub fn open(dek: &[u8; DEK_LEN], sealed: &[u8], aad: &[u8]) -> Result<Vec<u8>, CryptoError> {
    if sealed.len() < NONCE_LEN + TAG_LEN {
        return Err(CryptoError::Malformed);
    }
    let (nonce, ciphertext) = sealed.split_at(NONCE_LEN);
    let nonce: [u8; NONCE_LEN] = nonce.try_into().map_err(|_| CryptoError::Malformed)?;
    cipher(dek)
        .decrypt(
            &Nonce::from(nonce),
            Payload {
                msg: ciphertext,
                aad,
            },
        )
        .map_err(|_| CryptoError::Authentication)
}

fn split_kid(wrap: &[u8]) -> Result<(&str, &[u8]), CryptoError> {
    let (&len, rest) = wrap.split_first().ok_or(CryptoError::Malformed)?;
    let len = usize::from(len);
    if rest.len() < len + NONCE_LEN + TAG_LEN {
        return Err(CryptoError::Malformed);
    }
    let (kid, rest) = rest.split_at(len);
    let kid = std::str::from_utf8(kid).map_err(|_| CryptoError::Malformed)?;
    Ok((kid, rest))
}

fn random_nonce() -> Result<[u8; NONCE_LEN], CryptoError> {
    <[u8; NONCE_LEN]>::try_generate().map_err(|_| CryptoError::Authentication)
}

/// A fresh 256-bit DEK.
pub fn random_dek() -> Result<[u8; DEK_LEN], CryptoError> {
    <[u8; DEK_LEN]>::try_generate().map_err(|_| CryptoError::Authentication)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kek() -> Kek {
        Kek {
            kid: "k1".into(),
            key: [9u8; DEK_LEN],
        }
    }

    fn lookup(kid: &str) -> Option<[u8; DEK_LEN]> {
        (kid == "k1").then_some([9u8; DEK_LEN])
    }

    #[test]
    fn wrap_round_trip_and_wrong_key_fails() {
        let dek = [3u8; DEK_LEN];
        let wrap = wrap_dek(&kek(), &dek).unwrap();
        assert_eq!(unwrap_dek(&wrap, &lookup).unwrap(), dek);

        let wrong = |kid: &str| (kid == "k1").then_some([8u8; DEK_LEN]);
        assert_eq!(unwrap_dek(&wrap, &wrong), Err(CryptoError::Authentication));
        assert_eq!(
            unwrap_dek(&wrap, &|_| None),
            Err(CryptoError::UnknownKid("k1".into()))
        );
        assert_eq!(unwrap_dek(&[0], &lookup), Err(CryptoError::Malformed));
    }

    #[test]
    fn chunk_round_trip_binds_the_object_key() {
        let dek = [4u8; DEK_LEN];
        let aad = b"replay/dev/session/00000000-chunk";
        let sealed = seal(&dek, b"{\"events\":[]}", aad).unwrap();
        assert_eq!(open(&dek, &sealed, aad).unwrap(), b"{\"events\":[]}");

        let other = [5u8; DEK_LEN];
        assert_eq!(open(&other, &sealed, aad), Err(CryptoError::Authentication));
        assert_eq!(
            open(&dek, &sealed, b"replay/dev/other/00000000-chunk"),
            Err(CryptoError::Authentication)
        );
        assert_eq!(open(&dek, &[0; 8], aad), Err(CryptoError::Malformed));
    }

    #[test]
    fn two_seals_of_the_same_plaintext_differ() {
        let dek = [1u8; DEK_LEN];
        let a = seal(&dek, b"same", b"aad").unwrap();
        let b = seal(&dek, b"same", b"aad").unwrap();
        assert_ne!(a, b);
        assert_eq!(
            open(&dek, &a, b"aad").unwrap(),
            open(&dek, &b, b"aad").unwrap()
        );
    }
}

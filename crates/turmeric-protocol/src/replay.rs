//! Replay chunk contracts shared by ingest, the API and the store.
//!
//! The DEK wrap format lives in [`crate::replay_crypto`]. These are the
//! per-deployment KEK map, the lookup every unwrap uses, and the session key
//! state a caller must honour before writing plaintext.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use crate::replay_crypto::{self, CryptoError, DEK_LEN};

/// Resolves a KEK `kid` to its raw key. `None` means the `kid` is not configured.
pub type KekLookup = Arc<dyn Fn(&str) -> Option<[u8; DEK_LEN]> + Send + Sync>;

/// The configured KEKs, keyed by the `kid` stored in every wrap.
///
/// Constructed once from deployment secrets, then shared with the ingest and
/// API roles. [`lookup`](Self::lookup) is the only KEK lookup builder, so both
/// roles apply the same 32-byte rule.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct KekMap {
    keys: BTreeMap<String, Vec<u8>>,
}

impl fmt::Debug for KekMap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KekMap")
            .field("kids", &self.keys.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl KekMap {
    pub fn new(keys: BTreeMap<String, Vec<u8>>) -> Self {
        Self { keys }
    }

    /// The configured key for `kid`, or `None` when it is absent or not 32 bytes.
    pub fn get(&self, kid: &str) -> Option<[u8; DEK_LEN]> {
        self.keys
            .get(kid)
            .and_then(|key| key.as_slice().try_into().ok())
    }

    /// Builds the lookup closure. Kids that are not 32 bytes are ignored;
    /// configuration validation rejects those before this runs.
    pub fn lookup(&self) -> KekLookup {
        let keys = self.keys.clone();
        Arc::new(move |kid: &str| keys.get(kid).and_then(|key| key.as_slice().try_into().ok()))
    }

    pub fn keys(&self) -> impl Iterator<Item = &String> {
        self.keys.keys()
    }
}

/// What a session's key object says right now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionKey {
    /// The DEK, unwrapped. `key_ref` is the object key of the wrap.
    Open { dek: [u8; DEK_LEN], key_ref: String },
    /// The tombstone exists. Chunks must not be stored or decrypted.
    Shredded,
}

/// Encrypts `plaintext` under the session DEK, bound to `object_key`.
pub fn seal_chunk(
    dek: &[u8; DEK_LEN],
    object_key: &str,
    plaintext: &[u8],
) -> Result<Vec<u8>, CryptoError> {
    replay_crypto::seal(dek, plaintext, object_key.as_bytes())
}

/// Decrypts a chunk sealed by [`seal_chunk`]. The wrong DEK, or a ciphertext
/// moved to a different object key, fails authentication.
pub fn open_chunk(
    dek: &[u8; DEK_LEN],
    object_key: &str,
    sealed: &[u8],
) -> Result<Vec<u8>, CryptoError> {
    replay_crypto::open(dek, sealed, object_key.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn map() -> KekMap {
        KekMap::new(BTreeMap::from([
            ("k1".to_owned(), vec![9u8; DEK_LEN]),
            ("short".to_owned(), vec![1u8; 8]),
        ]))
    }

    #[test]
    fn lookup_accepts_only_configured_32_byte_keys() {
        let lookup = map().lookup();
        assert_eq!(lookup("k1"), Some([9u8; DEK_LEN]));
        assert_eq!(lookup("short"), None);
        assert_eq!(lookup("unknown"), None);
    }

    #[test]
    fn get_matches_lookup() {
        let map = map();
        assert_eq!(map.get("k1"), Some([9u8; DEK_LEN]));
        assert_eq!(map.get("short"), None);
        assert_eq!(map.get("unknown"), None);
    }
}

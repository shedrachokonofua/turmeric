//! Per-session envelope encryption for replay chunks (`spec/replay.md`).
//!
//! A session has one 256-bit DEK. The first chunk wraps it under the project's
//! active KEK and stores the wrap at `replay/{project}/{session}/key` with a
//! conditional put; a concurrent first chunk reads the winner's wrap. Chunks
//! are AES-256-GCM under that DEK, bound to their object key.
//!
//! [`shred_session`] writes a tombstone at `replay/{project}/{session}/shredded`
//! before it deletes the key. [`open_session`] refuses to mint a DEK while the
//! tombstone exists, so a late upload after shred cannot recreate a usable key.
//! Deleting the key object alone would not: the next chunk would generate one.

use std::sync::Arc;

use bytes::Bytes;
use turmeric_objects::keys::{self, KeyError};
use turmeric_objects::{Error as ObjectError, PutOutcome, Storage};
use turmeric_protocol::replay_crypto::{self, CryptoError, DEK_LEN, Kek};
/// The trailing segment of the wrapped DEK.
pub const KEY_SEGMENT: &str = "key";
/// The trailing segment of the durable deletion marker.
pub const SHREDDED_SEGMENT: &str = "shredded";

/// Resolves a KEK `kid` to its raw key. `None` means the `kid` is not configured.
pub type KekLookup = Arc<dyn Fn(&str) -> Option<[u8; DEK_LEN]> + Send + Sync>;

/// What a session's key object says right now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionKey {
    /// The DEK, unwrapped. `key_ref` is the object key of the wrap.
    Open { dek: [u8; DEK_LEN], key_ref: String },
    /// The tombstone exists. Chunks must not be stored or decrypted.
    Shredded,
}

/// Why a session key could not be opened, created, or shredded.
#[derive(Debug, thiserror::Error)]
pub enum ReplayError {
    #[error(transparent)]
    Key(#[from] KeyError),
    #[error(transparent)]
    Object(#[from] ObjectError),
    #[error(transparent)]
    Crypto(#[from] CryptoError),
}

/// Opens the session, creating its DEK when this is the first chunk.
///
/// The tombstone wins over everything: a shredded session returns
/// [`SessionKey::Shredded`] and nothing is written. Two concurrent callers
/// resolve to one DEK — the loser of the conditional put reads the winner's
/// wrap instead of keeping the key it generated.
pub async fn open_session(
    storage: &Storage,
    project_id: &str,
    session_id: &str,
    active: &Kek,
    lookup: &KekLookup,
) -> Result<SessionKey, ReplayError> {
    open_session_inner(storage, project_id, session_id, active, lookup, |_| {
        std::future::ready(())
    })
    .await
}

async fn open_session_inner<F, Fut>(
    storage: &Storage,
    project_id: &str,
    session_id: &str,
    active: &Kek,
    lookup: &KekLookup,
    checkpoint: F,
) -> Result<SessionKey, ReplayError>
where
    F: Fn(u8) -> Fut,
    Fut: Future<Output = ()>,
{
    let key_ref = keys::replay_key(project_id, session_id, KEY_SEGMENT)?;
    let tombstone = keys::replay_key(project_id, session_id, SHREDDED_SEGMENT)?;
    if tombstone_exists(storage, &tombstone).await? {
        return Ok(SessionKey::Shredded);
    }
    let existing = read_dek(storage, &key_ref, lookup).await?;
    checkpoint(0).await;
    let dek = if let Some(dek) = existing {
        Some(dek)
    } else {
        let candidate = replay_crypto::random_dek()?;
        let wrap = replay_crypto::wrap_dek(active, &candidate)?;
        match storage
            .put_if_absent(
                &key_ref,
                Bytes::from(wrap),
                Some("application/octet-stream"),
            )
            .await?
        {
            PutOutcome::Created => Some(candidate),
            PutOutcome::AlreadyExists => read_dek(storage, &key_ref, lookup).await?,
        }
    };
    checkpoint(1).await;
    // Check after every read/create path: shred may have removed the winner's
    // wrap while a conditional-put loser was reading it.
    if tombstone_exists(storage, &tombstone).await? {
        storage.delete(&key_ref).await?;
        return Ok(SessionKey::Shredded);
    }
    let dek = dek.ok_or_else(|| ObjectError::NotFound {
        target: key_ref.clone(),
    })?;
    Ok(SessionKey::Open { dek, key_ref })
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

/// Reads and decrypts one stored chunk. A missing chunk is `Ok(None)`;
/// a shredded session returns an authentication error.
pub async fn load_chunk(
    storage: &Storage,
    project_id: &str,
    session_id: &str,
    chunk: &str,
    lookup: &KekLookup,
) -> Result<Option<Vec<u8>>, ReplayError> {
    let object_key = keys::replay_key(project_id, session_id, chunk)?;
    let tombstone = keys::replay_key(project_id, session_id, SHREDDED_SEGMENT)?;
    if tombstone_exists(storage, &tombstone).await? {
        return Err(ReplayError::Crypto(CryptoError::Authentication));
    }
    let key_ref = keys::replay_key(project_id, session_id, KEY_SEGMENT)?;
    let Some(dek) = read_dek(storage, &key_ref, lookup).await? else {
        return Ok(None);
    };
    let Some(sealed) = read_optional(storage, &object_key).await? else {
        return Ok(None);
    };
    let plaintext = open_chunk(&dek, &object_key, sealed.as_ref())?;
    if tombstone_exists(storage, &tombstone).await? {
        return Err(CryptoError::Authentication.into());
    }
    Ok(Some(plaintext))
}

/// Immediate delete for one session (spec §17).
///
/// The tombstone is written first, then the wrapped DEK is deleted. In-flight
/// callers may retain a DEK or write ciphertext, but cannot reopen the session.
/// The marker must outlive all possible retries; never expire it independently.
pub async fn shred_session(
    storage: &Storage,
    project_id: &str,
    session_id: &str,
) -> Result<(), ReplayError> {
    let tombstone = keys::replay_key(project_id, session_id, SHREDDED_SEGMENT)?;
    let key_ref = keys::replay_key(project_id, session_id, KEY_SEGMENT)?;
    storage
        .put_if_absent(
            &tombstone,
            Bytes::from_static(b"shredded"),
            Some("application/octet-stream"),
        )
        .await?;
    match storage.delete(&key_ref).await {
        Ok(()) => Ok(()),
        Err(error) if error.is_not_found() => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// The object key of one chunk: `replay/{project}/{session}/{seq:08}-{chunk_id}`.
pub fn chunk_key(
    project_id: &str,
    session_id: &str,
    seq: u64,
    chunk_id: &str,
) -> Result<String, KeyError> {
    keys::replay_key(project_id, session_id, &chunk_name(seq, chunk_id))
}

/// `{seq:08}-{chunk_id}`, the trailing segment of a chunk object.
pub fn chunk_name(seq: u64, chunk_id: &str) -> String {
    format!("{seq:08}-{chunk_id}")
}

async fn read_dek(
    storage: &Storage,
    key_ref: &str,
    lookup: &KekLookup,
) -> Result<Option<[u8; DEK_LEN]>, ReplayError> {
    let Some(wrap) = read_optional(storage, key_ref).await? else {
        return Ok(None);
    };
    Ok(Some(replay_crypto::unwrap_dek(wrap.as_ref(), &**lookup)?))
}

async fn read_optional(storage: &Storage, key: &str) -> Result<Option<Bytes>, ObjectError> {
    match storage.get(key).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error) if error.is_not_found() => Ok(None),
        Err(error) => Err(error),
    }
}

async fn tombstone_exists(storage: &Storage, key: &str) -> Result<bool, ObjectError> {
    match storage.head(key).await {
        Ok(_) => Ok(true),
        Err(error) if error.is_not_found() => Ok(false),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests;

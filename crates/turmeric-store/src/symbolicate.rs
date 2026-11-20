//! Object-storage maps for the errors worker. Loads are bounded and cached
//! parsed tokens live in one symbolicator shared by every batch.

use std::collections::HashMap;

use bytes::Bytes;
use turmeric_objects::Storage;
use turmeric_symbolicate::{Artifacts, MAX_MAP_BYTES, Reason};

/// Holds only the most recently loaded raw map. Parsed maps are retained by
/// the symbolicator's byte-bounded cache, and the batch budget remembers
/// failed keys and the most recent uncached entry, so a repeated key does not
/// fetch again. One raw body at a time keeps the batch's RSS bounded.
pub struct StoredMaps {
    storage: Option<Storage>,
    loaded: HashMap<String, Result<Bytes, Reason>>,
}

impl StoredMaps {
    pub fn new(storage: Option<Storage>) -> Self {
        Self {
            storage,
            loaded: HashMap::new(),
        }
    }
}

impl Artifacts for StoredMaps {
    async fn load_map(&mut self, key: &str, limit: usize) -> Result<(), Reason> {
        if self.loaded.contains_key(key) {
            return Ok(());
        }
        self.loaded.clear();
        let Some(storage) = &self.storage else {
            self.loaded.insert(key.to_owned(), Err(Reason::MissingMap));
            return Ok(());
        };
        let outcome = match storage.get_limited(key, limit.min(MAX_MAP_BYTES)).await {
            Ok(bytes) => Ok(bytes),
            Err(error) if error.is_not_found() => Err(Reason::MissingMap),
            Err(turmeric_objects::Error::Oversized { .. }) => Err(Reason::OversizedMap),
            Err(error) => {
                tracing::warn!(%error, "sourcemap read failed; the frame stays raw");
                Err(Reason::Unavailable)
            }
        };
        self.loaded.insert(key.to_owned(), outcome);
        Ok(())
    }

    fn map(&self, key: &str, limit: usize) -> Result<&[u8], Reason> {
        match self.loaded.get(key) {
            Some(Ok(bytes)) if bytes.len() > limit => Err(Reason::OversizedMap),
            Some(Ok(bytes)) => Ok(bytes),
            Some(Err(reason)) => Err(*reason),
            None => Err(Reason::MissingMap),
        }
    }
}

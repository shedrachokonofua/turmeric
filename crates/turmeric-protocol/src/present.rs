//! The tri-state field shared by control and query contracts.

use serde::{Deserialize, Deserializer};

/// Deserializes a nullable field that may be absent: absent is `None`, `null` is
/// `Some(None)` (release), and a value is `Some(Some(value))`. Pair it with
/// `#[serde(default)]` so an absent key stays `None`.
pub fn present<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

//! Key builders for the three object-storage prefixes of spec §8.2:
//!
//! - [`replay_key`][]: `replay/{project_id}/{session_id}/{chunk}`
//! - [`asset_key`][]: `assets/{project_id}/{hash}`
//! - [`sourcemap_key`][]: `sourcemaps/{project_id}/{release}/{path}`
//!
//! Every segment is validated before it is joined, so a caller-supplied ID or
//! path can never add a segment, climb out of the prefix with `..`, or turn an
//! empty value into a doubled slash. [`turmeric_protocol::valid_project_id`]
//! is the same rule the config and NATS subjects use.

/// Longest accepted object key, leaving room under S3's 1024-byte limit for a
/// future suffix.
const MAX_KEY_LEN: usize = 1000;
/// Longest accepted single path segment.
const MAX_SEGMENT_LEN: usize = 128;
/// Shortest and longest accepted content hash. SHA-256 hex is 64 characters;
/// base64url of a SHA-256 digest is 43.
const MIN_HASH_LEN: usize = 16;
const MAX_HASH_LEN: usize = 128;

/// A caller value that would produce an invalid or prefix-escaping key.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum KeyError {
    #[error("invalid project id {0:?}: must match ^[a-z0-9_-]{{1,64}}$")]
    ProjectId(String),
    #[error(
        "{field} {value:?} must be one path segment matching ^[A-Za-z0-9._-]{{1,128}}$ and not be . or .."
    )]
    Segment { field: &'static str, value: String },
    #[error("content hash {0:?} must match ^[A-Za-z0-9_-]{{16,128}}$")]
    Hash(String),
    #[error("object key {0:?} exceeds {MAX_KEY_LEN} bytes")]
    TooLong(String),
}

/// `replay/{project_id}/{session_id}/{chunk}` (spec §8.2).
///
/// `chunk` is a caller-chosen file name such as `0000000001.rrweb`; the
/// encoding of a chunk is ingest's contract, not the key's.
pub fn replay_key(project_id: &str, session_id: &str, chunk: &str) -> Result<String, KeyError> {
    let project_id = project(project_id)?;
    check_segment("session_id", session_id)?;
    check_segment("chunk", chunk)?;
    finish(format!("replay/{project_id}/{session_id}/{chunk}"))
}

/// `assets/{project_id}/{hash}` for a content-addressed asset (spec §8.2).
///
/// `hash` is the digest the writer computed over the asset, as lowercase hex
/// or unpadded base64url the SDK and workers agree on.
pub fn asset_key(project_id: &str, hash: &str) -> Result<String, KeyError> {
    let project_id = project(project_id)?;
    if !(MIN_HASH_LEN..=MAX_HASH_LEN).contains(&hash.len())
        || !hash
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(KeyError::Hash(hash.to_owned()));
    }
    finish(format!("assets/{project_id}/{hash}"))
}

/// `sourcemaps/{project_id}/{release}/{path}` (spec §8.2).
///
/// `path` may nest the way a build's sourcemap layout does (`js/app.js.map`);
/// each segment is validated on its own.
pub fn sourcemap_key(project_id: &str, release: &str, path: &str) -> Result<String, KeyError> {
    let project_id = project(project_id)?;
    check_segment("release", release)?;
    if path.is_empty() {
        return Err(segment("path", path));
    }
    for part in path.split('/') {
        check_segment("sourcemap path", part)?;
    }
    finish(format!("sourcemaps/{project_id}/{release}/{path}"))
}

fn project(project_id: &str) -> Result<&str, KeyError> {
    if turmeric_protocol::valid_project_id(project_id) {
        Ok(project_id)
    } else {
        Err(KeyError::ProjectId(project_id.to_owned()))
    }
}

fn check_segment(field: &'static str, value: &str) -> Result<(), KeyError> {
    let valid = (1..=MAX_SEGMENT_LEN).contains(&value.len())
        && value != "."
        && value != ".."
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'));
    if valid {
        Ok(())
    } else {
        Err(segment(field, value))
    }
}

fn segment(field: &'static str, value: &str) -> KeyError {
    KeyError::Segment {
        field,
        value: value.to_owned(),
    }
}

fn finish(key: String) -> Result<String, KeyError> {
    if key.len() > MAX_KEY_LEN {
        return Err(KeyError::TooLong(key));
    }
    Ok(key)
}

/// The three §8.2 prefixes, for callers that build their own listing prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyKind {
    Replay,
    Assets,
    Sourcemaps,
}

impl KeyKind {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Replay => "replay",
            Self::Assets => "assets",
            Self::Sourcemaps => "sourcemaps",
        }
    }

    /// `{kind}/{project_id}/`, the prefix that contains every object of this
    /// kind for the project.
    pub fn prefix(self, project_id: &str) -> Result<String, KeyError> {
        let project_id = project(project_id)?;
        finish(format!("{}/{project_id}/", self.as_str()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HASH: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    #[test]
    fn builds_the_three_section_prefixes() {
        assert_eq!(
            replay_key("dev", "session-1", "0000000001.rrweb").unwrap(),
            "replay/dev/session-1/0000000001.rrweb"
        );
        assert_eq!(
            asset_key("dev", HASH).unwrap(),
            format!("assets/dev/{HASH}")
        );
        assert_eq!(
            sourcemap_key("dev", "1.2.3", "js/app.js.map").unwrap(),
            "sourcemaps/dev/1.2.3/js/app.js.map"
        );
        assert_eq!(KeyKind::Replay.prefix("dev").unwrap(), "replay/dev/");
        assert_eq!(KeyKind::Assets.prefix("dev").unwrap(), "assets/dev/");
        assert_eq!(
            KeyKind::Sourcemaps.prefix("dev").unwrap(),
            "sourcemaps/dev/"
        );
    }

    #[test]
    fn rejects_project_ids_that_escape_the_prefix() {
        for id in ["../x", "/", "", "a/b", "..", "a.b", "A", "é"] {
            for error in [
                replay_key(id, "s", "c").unwrap_err(),
                asset_key(id, HASH).unwrap_err(),
                sourcemap_key(id, "r", "f").unwrap_err(),
                KeyKind::Replay.prefix(id).unwrap_err(),
            ] {
                assert!(matches!(error, KeyError::ProjectId(_)), "{id:?}: {error:?}");
            }
        }
    }

    #[test]
    fn rejects_segments_that_are_empty_dotted_or_multiple_segments() {
        for session in ["", "../x", "a/b", ".", "..", "a b", "a\\b"] {
            assert!(
                matches!(
                    replay_key("dev", session, "c"),
                    Err(KeyError::Segment {
                        field: "session_id",
                        ..
                    })
                ),
                "{session:?}"
            );
        }
        for chunk in ["", "../x", "a/b", ".", "..", "a b"] {
            assert!(
                matches!(
                    replay_key("dev", "s", chunk),
                    Err(KeyError::Segment { field: "chunk", .. })
                ),
                "{chunk:?}"
            );
        }
        for release in ["", "../r", "a/b", ".", ".."] {
            assert!(
                matches!(
                    sourcemap_key("dev", release, "f"),
                    Err(KeyError::Segment {
                        field: "release",
                        ..
                    })
                ),
                "{release:?}"
            );
        }
        for path in ["", "/", "../x", "a//b", "a/./b", "a/../b", "a//", "a/"] {
            assert!(
                matches!(
                    sourcemap_key("dev", "r", path),
                    Err(KeyError::Segment { .. })
                ),
                "{path:?}"
            );
        }
    }

    #[test]
    fn rejects_hashes_that_are_empty_short_dotted_or_nested() {
        for hash in [
            "",
            "abcd",
            "../0123456789abcdef",
            "0123456789abcde/f",
            "0123456789abcdef=",
        ] {
            assert!(
                matches!(asset_key("dev", hash), Err(KeyError::Hash(_))),
                "{hash:?}"
            );
        }
    }

    #[test]
    fn rejects_keys_over_the_length_bound() {
        let path = std::iter::repeat_n("a".repeat(MAX_SEGMENT_LEN), 8)
            .collect::<Vec<_>>()
            .join("/");
        assert!(matches!(
            sourcemap_key("dev", "r", &path),
            Err(KeyError::TooLong(_))
        ));

        let session = "s".repeat(MAX_SEGMENT_LEN);
        let chunk = "c".repeat(MAX_SEGMENT_LEN);
        let key = replay_key(&"p".repeat(64), &session, &chunk).unwrap();
        assert!(key.len() <= MAX_KEY_LEN);
    }
}

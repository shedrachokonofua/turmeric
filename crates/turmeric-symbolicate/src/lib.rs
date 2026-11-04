//! Local-artifact symbolication; no URL is ever fetched and failures are row data.
//!
//! Coordinates: SDK input and output lines/columns are one-based (spec §8.2).
//! Source map v3 tokens are zero-based on the wire; cached tokens keep lines
//! one-based and columns zero-based, so lookup uses the frame line as-is and
//! `column - 1`, and output adds one to the source column.
//! Only HTTP(S) frames with the page's origin are in-app (opaque origins excluded).
//!
//! Fingerprint v1: SHA-256 over length-prefixed UTF-8 fields (u64 big-endian
//! byte lengths), beginning with `turmeric-error-v1`, exception type, then `stack`
//! and up to five successfully symbolicated in-app frames in stack order. Each
//! frame contributes source, function (empty if absent), decimal line and column.
//! Sources have query/fragment removed, backslashes changed to slashes, and
//! leading `webpack:///`, `./` removed. Release and generated location never enter
//! the hash. If no such frames exist, use `message` and the message template:
//! ASCII alphanumeric/underscore/hyphen runs containing any digit become `?`,
//! then whitespace is collapsed. Output is `v1:` plus lowercase hex digest.
//!
//! Cache defaults to 8 MiB, leaving room in the worker's ~100 MiB RSS budget.
//! It retains flattened 20-byte tokens plus one 8-byte run per generated line,
//! not source contents or the parser's map. Each token indexes per-entry
//! `Arc<str>` source and name tables that hold only the raw strings its
//! mappings reference, so a name repeated by tokens costs four bytes, not a
//! string, and an unreferenced source or name is never copied. A map's nonempty
//! `sourceRoot` is retained once and joined onto referenced sources at lookup,
//! so original paths and fingerprints keep it. Accounted bytes include entry/key
//! storage, all vector capacities, the root and those interned tables.
//! Oversized entries are used once but never cached; zero disables caching. Raw
//! input is capped at 16 MiB before parsing. A map whose `mappings` holds more
//! than [`MAX_MAP_TOKENS`] separators is `OversizedMap` before the parser
//! allocates its tokens, and a decoded map over that many mappings is rejected
//! before flattening. A non-null `sections` (index) or `x_facebook_sources`
//! (Hermes) is `InvalidMap` before sourcemap decodes any nested `mappings`. That
//! bounds the token allocation of one parse. Other decoder allocations are not
//! yet bounded by a cap: the `names`, `sources` and `sourcesContent` arrays, and
//! unknown top-level values that serde buffers. They are not part of the
//! retained-cache budget. Only regular v3 maps are supported; indexed and Hermes
//! maps are `InvalidMap` and stay raw. Entries expire 30 seconds after loading,
//! independently of LRU hits. The next lookup reloads storage; replacement,
//! deletion and storage failures never reuse an expired map.
//!
//! The worker preloads bounded artifact bytes asynchronously through
//! [`Artifacts::load_map`], implements [`Artifacts::map`] over that snapshot,
//! and serializes [`SymbolicatedError`] into the error row before INSERT.
//! Storage failures must be returned as `Unavailable`, absence as `MissingMap`.
//! Cache hits never call `load_map`.

use regex::Regex;
use serde::{
    Deserializer, Serialize,
    de::{self, DeserializeSeed, IgnoredAny, MapAccess, Visitor},
};
use sha2::{Digest, Sha256};
use std::{
    borrow::Cow,
    collections::LinkedList,
    fmt,
    future::Future,
    mem::size_of,
    sync::{Arc, LazyLock},
    time::Instant,
};
use turmeric_objects::sourcemap_key;
use turmeric_protocol::ingested::IngestedStackFrame;
use turmeric_telemetry::Metrics;
use url::Url;

/// Hard cap for one map's raw bytes; larger maps stay raw (`OversizedMap`).
pub const MAX_MAP_BYTES: usize = 16 * 1024 * 1024;
/// Hard cap for one map's mappings; larger maps stay raw (`OversizedMap`).
/// sourcemap 9.3.2 sizes its token vector from the count of `,` and `;` in
/// `mappings` (`matches(...).count() + 10`), so the same cap is applied to
/// that separator count before `SourceMap::from_slice`. It then bounds one
/// flatten to `MAX_MAP_TOKENS * 20` bytes of tokens.
pub const MAX_MAP_TOKENS: usize = 2_000_000;
/// Default parsed-cache budget, sized to leave room in the worker's RSS target.
pub const DEFAULT_CACHE_BYTES: usize = 8 * 1024 * 1024;
/// Maximum age of parsed maps before reloading shared object storage.
pub const CACHE_MAX_AGE: std::time::Duration = std::time::Duration::from_secs(30);

/// Only stored bytes may be returned. Implementations must enforce `limit`
/// during reads, not after allocating an arbitrarily large object.
pub trait Artifacts: Send {
    /// Loads `key` without retaining more than `limit` bytes. Return
    /// `MissingMap` when absent, `OversizedMap` when the object exceeds
    /// `limit`, and `Unavailable` on storage failure. Called on a cache
    /// miss or expiry; the result is then borrowed through [`Self::map`].
    fn load_map(
        &mut self,
        key: &str,
        limit: usize,
    ) -> impl Future<Output = Result<(), Reason>> + Send {
        let _ = (key, limit);
        async { Ok(()) }
    }
    /// Bytes stored for `key`, after [`Self::load_map`] for a miss. Return
    /// `MissingMap` when absent, `OversizedMap` when the object exceeds
    /// `limit`, and `Unavailable` on storage failure.
    fn map(&self, key: &str, limit: usize) -> Result<&[u8], Reason>;
    /// Optional directive extracted from an already stored build artifact.
    /// Never obtain it by fetching the client URL. `None` uses upload naming.
    fn source_mapping_url(&self, _project: &str, _release: &str, _file: &str) -> Option<&str> {
        None
    }
}

/// Why a frame's `original` is absent; serialized in snake_case.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    /// No stored map at the project/release/path key.
    MissingMap,
    /// Not a regular v3 map; indexed and Hermes maps land here too.
    InvalidMap,
    /// Storage failed. The caller may retry the same record later.
    Unavailable,
    /// Raw map exceeds `MAX_MAP_BYTES` or holds more than `MAX_MAP_TOKENS`
    /// mappings; it was never flattened or cached.
    OversizedMap,
    /// Frame URL or stored `sourceMappingURL` is not an absolute HTTP(S) URL.
    InvalidUrl,
    /// Project, release or path is not a safe object key.
    InvalidKey,
    /// The error carries no release, so no map key can be named.
    MissingRelease,
    /// Frame line or column is absent or zero; both are one-based.
    InvalidCoordinates,
    /// The map has no token covering that generated position.
    NoMapping,
}

/// One-based original position and the map's optional symbol name.
#[derive(Debug, Serialize)]
pub struct Original {
    /// Source path as spelled by the map, query/fragment untouched.
    pub source: String,
    /// Original symbol name, when the map has one for this token.
    pub function: Option<String>,
    /// One-based line in the original source.
    pub line: u32,
    /// One-based column in the original source.
    pub column: u32,
}

/// One client frame with its symbolication outcome.
#[derive(Debug, Serialize)]
pub struct Frame {
    /// Client frame unchanged; always present, even when symbolication fails.
    pub raw: IngestedStackFrame,
    /// Frame and error page share an HTTP(S) origin (spec §8.1).
    pub in_app: bool,
    /// Present exactly when a stored map resolved the position.
    pub original: Option<Original>,
    /// Present exactly when `original` is absent.
    pub reason: Option<Reason>,
}

/// Row-ready symbolication result for one error record.
#[derive(Debug, Serialize)]
pub struct SymbolicatedError {
    /// One entry per input frame, in input order.
    pub frames: Vec<Frame>,
    /// Versioned fingerprint, `v1:` plus lowercase hex (see crate docs).
    pub fingerprint: String,
}

/// Interned-table index meaning "absent", sourcemap's `!0` sentinel.
const NO_INDEX: u32 = u32::MAX;

/// One flattened mapping. The generated line lives in [`Entry::lines`], so a
/// token is 20 bytes whatever its names are.
struct Token {
    /// Zero-based generated column; the frame column is compared as-is.
    column: u32,
    /// One-based original line; meaningful only when `source != NO_INDEX`.
    src_line: u32,
    /// One-based original column; meaningful only when `source != NO_INDEX`.
    src_col: u32,
    /// Dense index into `Entry::sources`, or `NO_INDEX` when the token maps
    /// nowhere.
    source: u32,
    /// Dense index into `Entry::names`, or `NO_INDEX` when the token has no
    /// name.
    function: u32,
}
/// The account of a token's own storage in [`Entry::bytes`].
const _: () = assert!(size_of::<Token>() == 20);

/// First token of one generated line; that line's tokens follow until the next
/// run. Tokens arrive sorted by generated position, so runs ascend.
struct Line {
    /// One-based generated line; the frame line is compared as-is.
    line: u32,
    /// Index of this line's first token in `Entry::tokens`.
    start: u32,
}
struct Entry {
    key: String,
    /// One run per generated line, in ascending line order.
    lines: Vec<Line>,
    tokens: Vec<Token>,
    /// Raw source paths referenced by a mapping, interned once. Indices are
    /// dense, not the map's own source ids.
    sources: Vec<Arc<str>>,
    /// Symbol names referenced by a mapping, interned once. Indices are dense,
    /// not the map's own name ids.
    names: Vec<Arc<str>>,
    /// The map's nonempty `sourceRoot`, retained once and joined onto
    /// referenced sources at lookup so original paths keep it.
    source_root: Option<Arc<str>>,
    bytes: usize,
    loaded_at: Instant,
}

impl Entry {
    /// Original position of `token`, resolving the interned tables; `None` when
    /// the token maps nowhere.
    fn original(&self, token: &Token) -> Option<Original> {
        let source = self.sources.get(token.source as usize)?;
        Some(Original {
            source: match &self.source_root {
                Some(root) => rooted_source(root, source),
                None => source.to_string(),
            },
            function: self
                .names
                .get(token.function as usize)
                .map(|name| name.to_string()),
            line: token.src_line,
            column: token.src_col,
        })
    }
}

/// `sourceRoot` semantics of the pinned parser: a relative source joins the
/// root (one trailing slash removed), while an absolute path or URL keeps
/// itself. Applying it at lookup keeps original paths and fingerprints
/// unchanged without copying the root onto every source.
fn rooted_source(root: &str, source: &str) -> String {
    let root = root.strip_suffix('/').unwrap_or(root);
    let absolute = !source.is_empty()
        && (source.starts_with('/') || source.starts_with("http:") || source.starts_with("https:"));
    if absolute {
        source.to_owned()
    } else {
        format!("{root}/{source}")
    }
}

/// Borrowed fields from an error record plus its tenant scope.
pub struct ErrorInput<'a> {
    pub project: &'a str,
    pub release: &'a str,
    /// Page URL of the error; selects in-app frames by origin.
    pub page: &'a str,
    /// Exception class; the fingerprint's first component.
    pub exception_type: &'a str,
    /// Raw message; only its number-stripped template feeds the fallback hash.
    pub message: &'a str,
    /// Client frames in input order, one-based line and column.
    pub stack: &'a [IngestedStackFrame],
}

pub struct Symbolicator {
    entries: LinkedList<Entry>,
    budget: usize,
    used: usize,
    metrics: Metrics,
}

impl Symbolicator {
    /// Creates a symbolicator whose accounted cache bytes stay within `budget`.
    pub fn new(budget: usize, metrics: Metrics) -> Self {
        Self {
            entries: LinkedList::new(),
            budget,
            used: 0,
            metrics,
        }
    }
    /// Accounted retained bytes, never above `budget`.
    pub fn cache_bytes(&self) -> usize {
        self.used
    }
    /// Drops every cached entry immediately; expiry also works across processes.
    pub fn clear(&mut self) {
        self.entries.clear();
        self.used = 0;
    }

    /// Symbolicates one error record. Never fails: an unresolved frame keeps
    /// its raw fields plus a `reason`, so the row can always be inserted.
    /// Uncached maps are loaded through [`Artifacts::load_map`] before lookup.
    pub async fn symbolicate(
        &mut self,
        artifacts: &mut impl Artifacts,
        input: ErrorInput<'_>,
    ) -> SymbolicatedError {
        let ErrorInput {
            project,
            release,
            page,
            exception_type,
            message,
            stack,
        } = input;
        let started = Instant::now();
        let page = http_url(page).ok();
        let mut frames = Vec::with_capacity(stack.len());
        for raw in stack {
            let file = http_url(&raw.url).ok();
            let in_app = file
                .as_ref()
                .zip(page.as_ref())
                .is_some_and(|(frame, page)| frame.origin() == page.origin());
            let result = self
                .resolve(artifacts, project, release, raw, file.as_ref())
                .await;
            let (original, reason) = match result {
                Ok(original) => (Some(original), None),
                Err(reason) => (None, Some(reason)),
            };
            frames.push(Frame {
                raw: raw.clone(),
                in_app,
                original,
                reason,
            });
        }
        let fingerprint = fingerprint(exception_type, message, &frames);
        self.metrics.record_symbolication(started.elapsed());
        SymbolicatedError {
            frames,
            fingerprint,
        }
    }

    async fn resolve(
        &mut self,
        artifacts: &mut impl Artifacts,
        project: &str,
        release: &str,
        frame: &IngestedStackFrame,
        file: Option<&Url>,
    ) -> Result<Original, Reason> {
        let (line, column) = frame
            .line
            .zip(frame.column)
            .filter(|(l, c)| *l > 0 && *c > 0)
            .ok_or(Reason::InvalidCoordinates)?;
        if release.is_empty() {
            return Err(Reason::MissingRelease);
        }
        let file = file.ok_or(Reason::InvalidUrl)?;
        let path = match artifacts.source_mapping_url(project, release, &frame.url) {
            Some(directive) => {
                let target = file.join(directive).map_err(|_| Reason::InvalidUrl)?;
                if !matches!(target.scheme(), "http" | "https") {
                    return Err(Reason::InvalidUrl);
                }
                target.path().trim_start_matches('/').to_owned()
            }
            None => format!("{}.map", file.path().trim_start_matches('/')),
        };
        let key = sourcemap_key(project, release, &path).map_err(|_| Reason::InvalidKey)?;
        let cached = self.entries.iter().position(|e| e.key == key).map(|index| {
            let mut suffix = self.entries.split_off(index);
            let entry = suffix.pop_front().expect("existing entry");
            self.entries.append(&mut suffix);
            self.used -= entry.bytes;
            entry
        });
        let entry = if let Some(entry) = cached.filter(|e| e.loaded_at.elapsed() < CACHE_MAX_AGE) {
            self.metrics.record_symbolication_cache(true);
            entry
        } else {
            self.metrics.record_symbolication_cache(false);
            let loaded_at = Instant::now();
            artifacts.load_map(&key, MAX_MAP_BYTES).await?;
            let bytes = artifacts.map(&key, MAX_MAP_BYTES)?;
            if bytes.len() > MAX_MAP_BYTES {
                return Err(Reason::OversizedMap);
            }
            let mut entry = parse(key, bytes)?;
            entry.loaded_at = loaded_at;
            entry
        };
        let original = lookup(&entry, line, column - 1);
        if entry.bytes <= self.budget {
            while entry.bytes > self.budget - self.used {
                let evicted = self.entries.pop_front().expect("budget holds an entry");
                self.used -= evicted.bytes;
            }
            self.used += entry.bytes;
            self.entries.push_back(entry);
        }
        original
    }
}

fn http_url(value: &str) -> Result<Url, Reason> {
    Url::parse(value)
        .ok()
        .filter(|u| matches!(u.scheme(), "http" | "https") && u.host_str().is_some())
        .ok_or(Reason::InvalidUrl)
}

fn parse(key: String, bytes: &[u8]) -> Result<Entry, Reason> {
    // Before `from_slice`, which reserves a `RawToken` per separator.
    check_mapping_separators(bytes)?;
    let mut map = sourcemap::SourceMap::from_slice(bytes).map_err(|_| Reason::InvalidMap)?;
    let count = map.get_token_count() as usize;
    if count > MAX_MAP_TOKENS {
        return Err(Reason::OversizedMap);
    }
    let mut lines: Vec<Line> = Vec::new();
    let mut tokens = Vec::with_capacity(count);
    let mut source_of: Vec<Option<u32>> = Vec::new();
    let mut name_of: Vec<Option<u32>> = Vec::new();
    let mut sources_used = 0u32;
    let mut names_used = 0u32;
    for token in map.tokens() {
        let Some(line) = token.get_dst_line().checked_add(1) else {
            continue;
        };
        // The parser sorts tokens by generated position, so a new line starts
        // only after every earlier line, and columns within a run ascend.
        debug_assert!(lines.last().is_none_or(|run| run.line <= line));
        if lines.last().is_none_or(|run| run.line != line) {
            lines.push(Line {
                line,
                start: tokens.len() as u32,
            });
        }
        let mut flattened = Token {
            column: token.get_dst_col(),
            src_line: 0,
            src_col: 0,
            source: NO_INDEX,
            function: NO_INDEX,
        };
        // Unmapped tokens and range endpoints carry sourcemap's `!0` sentinel;
        // an original position that overflows u32 leaves the token unmapped.
        if token.get_src_id() != NO_INDEX
            && let (Some(src_line), Some(src_col)) = (
                token.get_src_line().checked_add(1),
                token.get_src_col().checked_add(1),
            )
        {
            flattened.source = dense_id(&mut source_of, token.get_src_id(), &mut sources_used);
            if token.get_name_id() != NO_INDEX {
                flattened.function = dense_id(&mut name_of, token.get_name_id(), &mut names_used);
            }
            flattened.src_line = src_line;
            flattened.src_col = src_col;
        }
        tokens.push(flattened);
    }
    let source_ids = referenced_ids(&source_of, sources_used);
    let name_ids = referenced_ids(&name_of, names_used);
    // A nonempty `sourceRoot` makes the parser keep a prefixed copy of every
    // source, referenced or not. Retain the root once, drop that table, and
    // join the root onto referenced sources at lookup. A map with no mapped
    // token keeps no root; either way an entry over the cache budget is used
    // once, not cached.
    let source_root = if source_ids.is_empty() {
        None
    } else {
        map.get_source_root()
            .filter(|root| !root.is_empty())
            .map(Arc::<str>::from)
    };
    map.set_source_root(None::<&str>);
    // Only ids a mapping references are copied; unreferenced sources and names
    // are never interned.
    let sources: Vec<Arc<str>> = source_ids
        .iter()
        .map(|index| Arc::<str>::from(map.get_source(*index).unwrap_or("")))
        .collect();
    let names: Vec<Arc<str>> = name_ids
        .iter()
        .map(|index| Arc::<str>::from(map.get_name(*index).unwrap_or("")))
        .collect();
    drop(map);
    let bytes = size_of::<Entry>()
        + 2 * size_of::<usize>()
        + key.capacity()
        + lines.capacity() * size_of::<Line>()
        + tokens.capacity() * size_of::<Token>()
        + interned_bytes(&sources, sources.capacity())
        + interned_bytes(&names, names.capacity())
        + source_root
            .as_ref()
            .map_or(0, |root| 2 * size_of::<usize>() + root.len());
    Ok(Entry {
        key,
        lines,
        tokens,
        sources,
        names,
        source_root,
        bytes,
        loaded_at: Instant::now(),
    })
}

/// Rejects a body whose top-level `mappings` holds more than [`MAX_MAP_TOKENS`]
/// separators, and any body that is an index or Hermes map, before
/// `SourceMap::from_slice` decodes it.
///
/// sourcemap 9.3.2's `decode_regular` reserves `matches(',' or ';').count() + 10`
/// `RawToken`s (28 bytes) before any segment is validated, so a 16 MiB body of
/// one-field segments would allocate about 224 MiB first. This reads the body
/// with serde_json, the JSON layer sourcemap uses, so the key `mappings` and
/// its escapes mean what the decoder reads. Other values, such as
/// `sourcesContent` and `names`, are skipped without being copied. The read
/// stops as soon as the count passes the cap.
///
/// A non-null `sections` makes sourcemap decode each nested map with
/// `decode_regular`, and a non-null `x_facebook_sources` decodes its nested
/// mappings with `decode_hermes`. It rejects both bodies only after that
/// decode, and nested mappings are not counted here, so both are `InvalidMap`
/// at the key.
fn check_mapping_separators(bytes: &[u8]) -> Result<(), Reason> {
    let mut separators = 0usize;
    let parsed = serde_json::Deserializer::from_slice(strip_junk_header(bytes))
        .deserialize_map(RootVisitor(&mut separators));
    if separators > MAX_MAP_TOKENS {
        return Err(Reason::OversizedMap);
    }
    parsed.map_err(|_| Reason::InvalidMap)
}

/// Walks the top-level object and counts only the `mappings` value.
struct RootVisitor<'a>(&'a mut usize);

impl<'de> Visitor<'de> for RootVisitor<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a source map object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let separators = self.0;
        while let Some(key) = map.next_key::<Cow<'de, str>>()? {
            if key == "mappings" {
                map.next_value_seed(MappingsValue(&mut *separators))?;
            } else if key == "sections" || key == "x_facebook_sources" {
                map.next_value_seed(MustBeNull)?;
            } else {
                map.next_value::<IgnoredAny>()?;
            }
        }
        Ok(())
    }
}

/// A value that must be `null`. Anything else is an index or Hermes body,
/// which sourcemap rejects only after decoding its nested mappings.
struct MustBeNull;

impl<'de> DeserializeSeed<'de> for MustBeNull {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for MustBeNull {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("null")
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }
}

/// The `mappings` value: a string whose separators are counted, or `null`,
/// which sourcemap reads as empty. Anything else fails the decode anyway.
struct MappingsValue<'a>(&'a mut usize);

impl<'de> DeserializeSeed<'de> for MappingsValue<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for MappingsValue<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a mappings string")
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<(), E> {
        let separators = value
            .bytes()
            .filter(|byte| matches!(byte, b',' | b';'))
            .count();
        *self.0 = self.0.saturating_add(separators);
        if *self.0 > MAX_MAP_TOKENS {
            return Err(E::custom("mapping separators exceed the cap"));
        }
        Ok(())
    }
}

/// sourcemap 9.3.2 `strip_junk_header`: a leading `)]}'` line is skipped.
fn strip_junk_header(slice: &[u8]) -> &[u8] {
    if slice
        .first()
        .is_none_or(|byte| !matches!(byte, b')' | b']' | b'}' | b'\''))
    {
        return slice;
    }
    let mut need_newline = false;
    for (index, &byte) in slice.iter().enumerate() {
        if need_newline && byte != b'\n' {
            return &[];
        } else if matches!(byte, b')' | b']' | b'}' | b'\'') {
            continue;
        } else if byte == b'\r' {
            need_newline = true;
        } else if byte == b'\n' {
            return &slice[index..];
        }
    }
    &[]
}

/// Dense index of `raw`, recording it in `seen` the first time it appears.
/// `seen[raw]` is that dense index and `used` counts how many are assigned.
/// `NO_INDEX` is never a raw id here: callers filter sourcemap's sentinel, and
/// a `raw` that large cannot be a table index.
fn dense_id(seen: &mut Vec<Option<u32>>, raw: u32, used: &mut u32) -> u32 {
    let index = raw as usize;
    if seen.len() <= index {
        seen.resize(index + 1, None);
    }
    if let Some(dense) = seen[index] {
        return dense;
    }
    let dense = *used;
    *used += 1;
    seen[index] = Some(dense);
    dense
}

/// Parser ids that `dense_id` assigned, in dense order.
fn referenced_ids(seen: &[Option<u32>], used: u32) -> Vec<u32> {
    let mut ids = vec![0; used as usize];
    for (raw, dense) in seen.iter().enumerate() {
        if let Some(dense) = dense {
            ids[*dense as usize] = raw as u32;
        }
    }
    ids
}

/// Accounted bytes of one interned table: its slots plus each `Arc` header and
/// text, so a source or name referenced by many tokens is counted once.
fn interned_bytes(table: &[Arc<str>], capacity: usize) -> usize {
    capacity * size_of::<Arc<str>>()
        + table
            .iter()
            .map(|value| 2 * size_of::<usize>() + value.len())
            .sum::<usize>()
}

fn lookup(entry: &Entry, line: u32, column: u32) -> Result<Original, Reason> {
    let run = entry.lines.partition_point(|run| run.line <= line);
    let Some(index) = run.checked_sub(1) else {
        return Err(Reason::NoMapping);
    };
    let first = &entry.lines[index];
    if first.line != line {
        return Err(Reason::NoMapping);
    }
    let start = first.start as usize;
    let end = entry
        .lines
        .get(index + 1)
        .map_or(entry.tokens.len(), |next| next.start as usize);
    let tokens = &entry.tokens[start..end];
    tokens
        .partition_point(|token| token.column <= column)
        .checked_sub(1)
        .and_then(|index| tokens.get(index))
        .and_then(|token| entry.original(token))
        .ok_or(Reason::NoMapping)
}

fn normalize_source(source: &str) -> String {
    source
        .split(['?', '#'])
        .next()
        .unwrap_or("")
        .replace('\\', "/")
        .trim_start_matches("webpack:///")
        .trim_start_matches("./")
        .to_owned()
}

fn fingerprint(exception_type: &str, message: &str, frames: &[Frame]) -> String {
    let mut hash = Sha256::new();
    fn field(hash: &mut Sha256, value: &str) {
        hash.update((value.len() as u64).to_be_bytes());
        hash.update(value.as_bytes());
    }
    field(&mut hash, "turmeric-error-v1");
    field(&mut hash, exception_type);
    let originals: Vec<_> = frames
        .iter()
        .filter(|f| f.in_app)
        .filter_map(|f| f.original.as_ref())
        .take(5)
        .collect();
    if originals.is_empty() {
        static RUN: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"[A-Za-z0-9_-]*[0-9][A-Za-z0-9_-]*").unwrap());
        let template = RUN
            .replace_all(message, "?")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        field(&mut hash, "message");
        field(&mut hash, &template);
    } else {
        field(&mut hash, "stack");
        for o in originals {
            field(&mut hash, &normalize_source(&o.source));
            field(&mut hash, o.function.as_deref().unwrap_or(""));
            field(&mut hash, &o.line.to_string());
            field(&mut hash, &o.column.to_string());
        }
    }
    use std::fmt::Write as _;
    let mut output = String::with_capacity(67);
    output.push_str("v1:");
    for byte in hash.finalize() {
        write!(&mut output, "{byte:02x}").expect("string write");
    }
    output
}

#[cfg(test)]
mod tests {
    use super::{
        DEFAULT_CACHE_BYTES, Frame, IngestedStackFrame, MAX_MAP_BYTES, MAX_MAP_TOKENS, Reason,
        check_mapping_separators, fingerprint, parse,
    };

    /// A regular v3 map with `count` mappings on generated line 0, one column
    /// apart, all at the same original position and name. Each segment is
    /// `[dst col +1, source 0, source line 0, source col 0, name 0]`.
    fn map_with_tokens(count: usize) -> Vec<u8> {
        let mut mappings = String::with_capacity(count * 6);
        for index in 0..count {
            if index > 0 {
                mappings.push(',');
            }
            mappings.push_str("CAAAA");
        }
        format!(
            r#"{{"version":3,"sources":["src/app.js"],"names":["fn"],"mappings":"{mappings}"}}"#
        )
        .into_bytes()
    }

    #[test]
    fn parse_rejects_maps_over_token_cap() {
        let bytes = map_with_tokens(MAX_MAP_TOKENS + 1);
        assert!(bytes.len() < MAX_MAP_BYTES, "the map fits the raw byte cap");
        assert_eq!(
            parse("sourcemaps/p/r/assets/app.js.map".into(), &bytes).err(),
            Some(Reason::OversizedMap)
        );
    }

    /// `count` one-field segments (`A,A,...`). sourcemap 9.3.2 accepts them and
    /// reserves a `RawToken` per separator before it validates anything else.
    fn one_field_segments(count: usize) -> String {
        let mut segments = "A,".repeat(count);
        segments.pop();
        segments
    }

    #[test]
    fn separator_check_rejects_more_separators_than_the_cap() {
        let at_cap = format!(
            r#"{{"version":3,"sources":["a.js"],"names":[],"mappings":"{}"}}"#,
            one_field_segments(MAX_MAP_TOKENS + 1)
        );
        assert_eq!(check_mapping_separators(at_cap.as_bytes()), Ok(()));
        let over = format!(
            r#"{{"version":3,"sources":["a.js"],"names":[],"mappings":"{}"}}"#,
            one_field_segments(MAX_MAP_TOKENS + 2)
        );
        assert!(over.len() < MAX_MAP_BYTES, "the map fits the raw byte cap");
        assert_eq!(
            check_mapping_separators(over.as_bytes()),
            Err(Reason::OversizedMap)
        );
    }

    /// The key is read after JSON unescaping, as the decoder reads it, so an
    /// escaped spelling of `mappings` is counted too.
    #[test]
    fn separator_check_counts_an_escaped_mappings_key() {
        let bytes = format!(
            r#"{{"version":3,"sources":["a.js"],"names":[],"\u006dappings":"{}"}}"#,
            one_field_segments(MAX_MAP_TOKENS + 2)
        );
        assert_eq!(
            check_mapping_separators(bytes.as_bytes()),
            Err(Reason::OversizedMap)
        );
    }

    /// Only the `mappings` value is counted: a `sourcesContent` string full of
    /// separators is ordinary content.
    #[test]
    fn separator_check_ignores_separators_in_other_values() {
        let commas = ",".repeat(MAX_MAP_TOKENS + 5);
        let bytes = format!(
            r#"{{"version":3,"sources":["a.js"],"sourcesContent":["{commas}"],"names":[],"mappings":"AAAA"}}"#
        );
        assert_eq!(check_mapping_separators(bytes.as_bytes()), Ok(()));
    }

    /// Escaped quotes and backslashes, and brackets inside a string, must not
    /// move the count out of step with the decoder.
    #[test]
    fn separator_check_stays_in_step_across_escapes_and_brackets() {
        let bytes = format!(
            r#"{{"version":3,"sourcesContent":["x\\\"]}}\\"],"names":[],"mappings":"{}"}}"#,
            one_field_segments(MAX_MAP_TOKENS + 2)
        );
        assert_eq!(
            check_mapping_separators(bytes.as_bytes()),
            Err(Reason::OversizedMap)
        );
    }

    /// A non-null `sections` is an index map. sourcemap would decode the nested
    /// `mappings` before rejecting the body, so the check rejects it at the key.
    #[test]
    fn separator_check_rejects_index_maps_before_decode() {
        let nested = one_field_segments(MAX_MAP_TOKENS + 2);
        let bytes = format!(
            r#"{{"version":3,"sections":[{{"offset":{{"line":0,"column":0}},"map":{{"version":3,"sources":["a.js"],"names":[],"mappings":"{nested}"}}}}]}}"#
        );
        assert_eq!(
            check_mapping_separators(bytes.as_bytes()),
            Err(Reason::InvalidMap)
        );
    }

    /// A non-null `x_facebook_sources` is a Hermes map; its nested mappings are
    /// decoded per segment before sourcemap rejects the body.
    #[test]
    fn separator_check_rejects_hermes_maps_before_decode() {
        let bytes = r#"{"version":3,"sources":["a.js"],"names":[],"mappings":"AAAA","x_facebook_sources":[[{"names":[],"mappings":"A"}]]}"#;
        assert_eq!(
            check_mapping_separators(bytes.as_bytes()),
            Err(Reason::InvalidMap)
        );
    }

    /// `null` index and Hermes fields are ordinary: sourcemap decodes the body as
    /// a regular map, so the check accepts it and `parse` succeeds.
    #[test]
    fn separator_check_accepts_null_index_and_hermes_fields() {
        let bytes = r#"{"version":3,"sources":["a.js"],"names":[],"sections":null,"x_facebook_sources":null,"mappings":"AAAA"}"#;
        assert_eq!(check_mapping_separators(bytes.as_bytes()), Ok(()));
        assert!(parse("sourcemaps/p/r/assets/app.js.map".into(), bytes.as_bytes()).is_ok());
    }

    #[test]
    fn parsed_entry_bytes_per_token_is_bounded() {
        const TOKENS: usize = 100_000;
        let entry = parse(
            "sourcemaps/p/r/assets/app.js.map".into(),
            &map_with_tokens(TOKENS),
        )
        .expect("fixture parses");
        assert_eq!(entry.tokens.len(), TOKENS);
        assert_eq!(entry.lines.len(), 1);
        assert_eq!((entry.sources.len(), entry.names.len()), (1, 1));
        assert!(
            entry.bytes / TOKENS <= 24,
            "{} accounted bytes for {TOKENS} tokens",
            entry.bytes
        );
        // The acceptance's exact ratio, not a rounded one.
        assert!(
            entry.bytes <= 24 * TOKENS,
            "{} accounted bytes for {TOKENS} tokens",
            entry.bytes
        );
    }

    /// `names` holds millions of strings and `mappings` is empty, so no token
    /// references one. The raw map stays under 16 MiB.
    fn map_with_unused_names(count: usize) -> Vec<u8> {
        let mut names = String::with_capacity(count * 3);
        for index in 0..count {
            if index > 0 {
                names.push(',');
            }
            names.push_str("\"\"");
        }
        format!(r#"{{"version":3,"sources":["src/app.js"],"names":[{names}],"mappings":""}}"#)
            .into_bytes()
    }

    #[test]
    fn parse_ignores_unreferenced_names() {
        let bytes = map_with_unused_names(500_000);
        assert!(bytes.len() < MAX_MAP_BYTES, "the map fits the raw byte cap");
        let entry = parse("sourcemaps/p/r/assets/app.js.map".into(), &bytes).expect("parses");
        assert!(entry.tokens.is_empty());
        assert!(entry.lines.is_empty());
        assert!(entry.names.is_empty());
        assert!(entry.sources.is_empty());
        assert!(entry.source_root.is_none());
        assert!(
            entry.bytes < 4096,
            "{} bytes retained for no mappings",
            entry.bytes
        );
    }

    /// One mapping, one short source, and `sourceRoot` long enough that the
    /// parser's prefixed copy of every source would dominate memory.
    fn map_with_bloated_source_root() -> Vec<u8> {
        let root = "x".repeat(1_048_576);
        let mut sources = String::from(r#""app.js""#);
        for _ in 0..127 {
            sources.push_str(r#","""#);
        }
        format!(
            r#"{{"version":3,"sourceRoot":"{root}","sources":[{sources}],"names":[],"mappings":"AAAA"}}"#
        )
        .into_bytes()
    }

    #[test]
    fn parse_keeps_only_the_referenced_source() {
        let bytes = map_with_bloated_source_root();
        assert!(bytes.len() < MAX_MAP_BYTES, "the map fits the raw byte cap");
        let entry = parse("sourcemaps/p/r/assets/app.js.map".into(), &bytes).expect("parses");
        assert_eq!(entry.tokens.len(), 1);
        assert_eq!(entry.sources.len(), 1);
        assert_eq!(&*entry.sources[0], "app.js");
        assert!(entry.names.is_empty());
        let original = entry.original(&entry.tokens[0]).expect("mapped");
        assert_eq!(original.source, format!("{}/app.js", "x".repeat(1_048_576)));
        assert_eq!((original.line, original.column), (1, 1));
        assert!(original.function.is_none());
        // The root is retained once, not once per source.
        assert!(
            entry.bytes < 1_048_576 + 4096,
            "{} accounted bytes",
            entry.bytes
        );
    }

    fn map_with_source_root(root: &str) -> Vec<u8> {
        format!(
            r#"{{"version":3,"sourceRoot":"{root}","sources":["index.ts"],"names":["render"],"mappings":"AAAAA"}}"#
        )
        .into_bytes()
    }

    #[test]
    fn parse_keeps_source_root_in_original_paths() {
        let mut originals = Vec::new();
        for root in ["src/checkout", "src/receipt/"] {
            let entry = parse(
                "sourcemaps/p/r/assets/index.js.map".into(),
                &map_with_source_root(root),
            )
            .expect("parses");
            let original = entry.original(&entry.tokens[0]).expect("mapped");
            assert_eq!(original.function.as_deref(), Some("render"));
            originals.push(original);
        }
        let sources: Vec<&str> = originals.iter().map(|o| o.source.as_str()).collect();
        assert_eq!(sources, ["src/checkout/index.ts", "src/receipt/index.ts"]);
        // The v1 fingerprint hashes original sources, so the roots keep
        // otherwise identical errors in distinct groups.
        let frames: Vec<Frame> = originals
            .into_iter()
            .map(|original| Frame {
                raw: IngestedStackFrame {
                    url: "https://app.test/assets/index.js".into(),
                    function: "minified".into(),
                    line: Some(1),
                    column: Some(1),
                },
                in_app: true,
                original: Some(original),
                reason: None,
            })
            .collect();
        assert_ne!(
            fingerprint("TypeError", "", std::slice::from_ref(&frames[0])),
            fingerprint("TypeError", "", std::slice::from_ref(&frames[1]))
        );
    }

    #[test]
    fn oversized_referenced_text_is_used_once() {
        let source = "s".repeat(DEFAULT_CACHE_BYTES + 1);
        let bytes =
            format!(r#"{{"version":3,"sources":["{source}"],"names":[],"mappings":"AAAA"}}"#)
                .into_bytes();
        assert!(bytes.len() < MAX_MAP_BYTES, "the map fits the raw byte cap");
        let entry = parse("sourcemaps/p/r/assets/app.js.map".into(), &bytes)
            .expect("oversized entries still resolve");
        assert!(entry.bytes > DEFAULT_CACHE_BYTES);
        let original = entry.original(&entry.tokens[0]).expect("mapped");
        assert_eq!(original.source, source);
    }
}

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
//! Oversized entries are used once and never cached; the batch retains the most
//! recent one, so repeated frames of that map reuse one parse. Zero disables
//! caching. Raw input is capped at 16 MiB before parsing. Three budgets bound
//! one body before sourcemap decodes it: [`MAX_MAP_ELEMENTS`] for JSON elements
//! outside `mappings`, [`MAX_MAP_TOKENS`] for the `,` and `;` separators of
//! `mappings`, and [`MAX_OWNED_STRING_BYTES`] for the strings sourcemap copies
//! (`sourceRoot`, `sources`, `names`, `sourcesContent`, `mappings`, `file`,
//! `rangeMappings` and
//! `x_metro_module_paths`) and for the `sourceRoot`
//! length times the `sources` count, its per-source prefix copies. The keys
//! sourcemap types (`version`, `ignoreList`, `x_facebook_offsets`, `debugId` and
//! `debug_id`) are checked by type, since its error text quotes a string in full.
//! Crossing one
//! is `OversizedMap`. A non-null `sections` (index) or `x_facebook_sources`
//! (Hermes) is `InvalidMap` before sourcemap decodes any nested `mappings`, and
//! each segment must have 1, 4 or 5 fields, as sourcemap requires. spec §8.2
//! records the measured peak of one parse at these caps. Only regular v3 maps
//! are supported; indexed and Hermes maps are `InvalidMap` and stay raw.
//! Entries expire 30 seconds after loading,
//! independently of LRU hits. The next lookup reloads storage; replacement,
//! deletion and storage failures never reuse an expired map.
//!
//! Resolution output is bounded too. A resolved frame retains its source path
//! and function as owned [`Original`] strings, and the row persists them again
//! JSON-escaped. The errors worker passes one [`SymbolicationBudget`] shared by
//! the batch, initialized with [`MAX_SYMBOLICATED_BYTES_PER_BATCH`]; each frame
//! charges both forms before allocating, and a frame that does not fit, plus
//! every later frame of the batch, keeps its raw fields with `budget_exhausted`.
//!
//! Map work is bounded per batch as well. [`SymbolicationBudget`] starts with
//! [`MAX_MAP_FETCHES_PER_BATCH`] and [`MAX_MAP_PARSES_PER_BATCH`], so one batch
//! fetches and parses at most eight 16 MiB map bodies however many frames or
//! records it carries. Failed fetch or parse outcomes are remembered for the
//! batch, so repeated frames of a missing, invalid or oversized map cost no
//! further work. A frame that would need a fetch or parse after either cap is
//! spent keeps its raw fields with [`Reason::WorkExhausted`]; parsed-cache and
//! retained-entry hits still resolve because they add no map work.
//!
//! The worker preloads bounded artifact bytes asynchronously through
//! [`Artifacts::load_map`], implements [`Artifacts::map`] over that snapshot,
//! and serializes [`SymbolicatedError`] into the error row before INSERT.
//! Storage failures must be returned as `Unavailable`, absence as `MissingMap`.
//! Cache hits never call `load_map`.

use regex::Regex;
use serde::{
    Deserializer, Serialize,
    de::{self, DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor},
};
use sha2::{Digest, Sha256};
use std::{
    borrow::Cow,
    collections::{HashMap, LinkedList},
    fmt,
    future::Future,
    mem::size_of,
    sync::{Arc, LazyLock},
    time::{Duration, Instant},
};
use turmeric_objects::sourcemap_key;
use turmeric_protocol::ingested::IngestedStackFrame;
use turmeric_telemetry::Metrics;
use url::Url;

/// Hard cap for one map's raw bytes; larger maps stay raw (`OversizedMap`).
pub const MAX_MAP_BYTES: usize = 16 * 1024 * 1024;
/// Hard cap for one map body's JSON elements outside `mappings`: array elements
/// and object members at any depth, root members included. `names`, `sources`,
/// `sourcesContent` and unknown values share it. spec §8.2 records the measured
/// peak at this cap.
pub const MAX_MAP_ELEMENTS: usize = 150_000;
/// Hard cap for one map's mapping separators: `,` and `;` in its `mappings`.
/// sourcemap 9.3.2 reserves a `RawToken` per separator before it decodes, so
/// this bounds one parse's token allocation. Measured worst case (spec §8.2):
/// 475,000 separators peak at 99.30 MiB total with a 16 MiB body, and 500,000 at
/// 100.39 MiB, so 475,000 is the largest 25,000 step under the 100 MiB target.
/// A map whose lines carry no empty segment holds one more mapping than
/// separators, so `parse` also rejects a decoded token count over this cap.
pub const MAX_MAP_TOKENS: usize = 475_000;
/// Hard cap for the bytes of owned strings in one map body: the strings sourcemap
/// copies (`sourceRoot`, `sources`, `names`, `sourcesContent`, `mappings`, `file`,
/// `rangeMappings`, `x_metro_module_paths`), and the product of the `sourceRoot`
/// length and the `sources` count, because sourcemap prefixes every relative
/// source with the root. spec §8.2 records the measured peak.
pub const MAX_OWNED_STRING_BYTES: usize = 4 * 1024 * 1024;
/// Default parsed-cache budget, sized to leave room in the worker's RSS target.
pub const DEFAULT_CACHE_BYTES: usize = 8 * 1024 * 1024;
/// Per-batch cap for the owned strings symbolication adds to error rows: each
/// resolved frame's source path and function name, counted once as the
/// [`Original`] strings and once as the JSON-escaped text the row persists.
/// [`Entry::original`] charges both forms before allocating, and
/// [`Symbolicator::symbolicate`] stops resolving for the rest of the batch
/// when a frame does not fit. Without it, a 1 MiB errors batch of about 16,000
/// frames whose map source is near [`MAX_OWNED_STRING_BYTES`] would retain
/// tens of GiB in the one process-wide symbolicator.
///
/// Arithmetic against the worker's ~100 MiB RSS target: spec §8.2's measured
/// worst case at the map caps is 99.30 MiB, already including the 25.15 MiB
/// worker baseline, the 8 MiB parsed cache and the 16 MiB body. A batch's
/// resolved output adds at most this cap, so that worst case stays at
/// 99.80 MiB; the escaped row copy is charged from the same cap instead of
/// adding a second copy. No other cap depends on this one, and none changes.
pub const MAX_SYMBOLICATED_BYTES_PER_BATCH: usize = 512 * 1024;

/// Per-batch cap on object-storage map fetches. Each fetch reads at most
/// [`MAX_MAP_BYTES`], so one errors batch reads at most
/// `MAX_MAP_FETCHES_PER_BATCH * MAX_MAP_BYTES` = 128 MiB of map bodies.
/// Failures are remembered for the batch, so a repeated key costs no fetch.
pub const MAX_MAP_FETCHES_PER_BATCH: usize = 8;
/// Per-batch cap on map parses. Each parse reads at most [`MAX_MAP_BYTES`], so
/// one errors batch parses at most `MAX_MAP_PARSES_PER_BATCH * MAX_MAP_BYTES`
/// = 128 MiB of map bodies. A parsed entry too large for the default cache is
/// retained for the batch in one slot, so its repeated frames reuse one parse;
/// a different key replaces that slot. The slot is dropped before any other
/// parse, so the measured §8.2 parse peak does not gain another entry.
pub const MAX_MAP_PARSES_PER_BATCH: usize = 8;

/// Shared caps for one errors batch: resolved output bytes and map work.
///
/// [`Symbolicator::symbolicate`] takes one per batch and charges each frame
/// before it allocates that frame's [`Original`]. A charge that does not fit
/// spends the rest of the output budget: that frame and every later frame of
/// the batch keep their raw fields with [`Reason::BudgetExhausted`].
///
/// The budget also counts cache-miss fetches and parses, remembers failed map
/// keys, and keeps the most recent parsed entry too large for the symbolicator
/// cache. A frame that would need a fetch or parse after either
/// [`MAX_MAP_FETCHES_PER_BATCH`] or [`MAX_MAP_PARSES_PER_BATCH`] is spent keeps
/// its raw fields with [`Reason::WorkExhausted`]; parsed-cache and retained
/// entry hits still resolve. The store creates it with
/// [`MAX_SYMBOLICATED_BYTES_PER_BATCH`].
pub struct SymbolicationBudget {
    remaining: usize,
    fetches: usize,
    parses: usize,
    failures: HashMap<String, Reason>,
    uncached: Option<Entry>,
}

impl SymbolicationBudget {
    /// Creates a budget of `bytes` owned string bytes and the fixed per-batch
    /// map work caps.
    pub fn new(bytes: usize) -> Self {
        Self {
            remaining: bytes,
            fetches: 0,
            parses: 0,
            failures: HashMap::new(),
            uncached: None,
        }
    }
    /// Bytes still available to resolved frames.
    pub const fn remaining(&self) -> usize {
        self.remaining
    }
    /// Whether a charge has already exhausted the output budget.
    pub const fn spent(&self) -> bool {
        self.remaining == 0
    }
    /// Object-storage map fetches this batch has attempted, at most
    /// [`MAX_MAP_FETCHES_PER_BATCH`].
    pub const fn fetches(&self) -> usize {
        self.fetches
    }
    /// Map parses this batch has attempted, at most
    /// [`MAX_MAP_PARSES_PER_BATCH`].
    pub const fn parses(&self) -> usize {
        self.parses
    }
    /// Charges `bytes`; a charge that does not fit spends the rest so the
    /// batch stops resolving.
    fn charge(&mut self, bytes: usize) -> bool {
        if bytes > self.remaining {
            self.remaining = 0;
            false
        } else {
            self.remaining -= bytes;
            true
        }
    }
}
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
    /// Raw map exceeds `MAX_MAP_BYTES`, `MAX_MAP_ELEMENTS`, `MAX_MAP_TOKENS` or
    /// `MAX_OWNED_STRING_BYTES`; it was never flattened or cached.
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
    /// The batch's [`MAX_SYMBOLICATED_BYTES_PER_BATCH`] cannot hold this
    /// frame's source and function; it and the rest of the batch stay raw.
    BudgetExhausted,
    /// The batch's [`MAX_MAP_FETCHES_PER_BATCH`] or
    /// [`MAX_MAP_PARSES_PER_BATCH`] is spent; this frame needs map work the
    /// batch will not do. Parsed-cache and retained-entry hits still resolve.
    WorkExhausted,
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
    /// Original position of `token`, charging the owned source and function
    /// strings, and their escaped row copies, to `budget` before allocating.
    fn original(
        &self,
        token: &Token,
        budget: &mut SymbolicationBudget,
    ) -> Result<Original, Reason> {
        let source = self
            .sources
            .get(token.source as usize)
            .ok_or(Reason::NoMapping)?;
        let function = self.names.get(token.function as usize);
        let (source_len, source_json) = match &self.source_root {
            Some(root) => rooted_storage(root, source),
            None => (source.len(), json_escaped_len(source)),
        };
        let (function_len, function_json) = function
            .map(|name| (name.len(), json_escaped_len(name)))
            .unwrap_or((0, 0));
        if !budget.charge(source_len + source_json + function_len + function_json) {
            return Err(Reason::BudgetExhausted);
        }
        Ok(Original {
            source: match &self.source_root {
                Some(root) => rooted_source(root, source),
                None => String::from(&**source),
            },
            function: function.map(|name| String::from(&**name)),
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
    if absolute_source(source) {
        String::from(source)
    } else {
        let mut rooted = String::with_capacity(root.len() + 1 + source.len());
        rooted.push_str(root);
        rooted.push('/');
        rooted.push_str(source);
        rooted
    }
}

fn absolute_source(source: &str) -> bool {
    !source.is_empty()
        && (source.starts_with('/') || source.starts_with("http:") || source.starts_with("https:"))
}

/// Raw and JSON-escaped byte lengths of [`rooted_source`]'s output.
fn rooted_storage(root: &str, source: &str) -> (usize, usize) {
    let root = root.strip_suffix('/').unwrap_or(root);
    if absolute_source(source) {
        (source.len(), json_escaped_len(source))
    } else {
        (
            root.len() + 1 + source.len(),
            json_escaped_len(root) + 1 + json_escaped_len(source),
        )
    }
}

/// Bytes `serde_json` writes for `value` inside a JSON string: quote and
/// backslash double, the short control escapes double, other control bytes
/// become `\u00XX`, and non-ASCII UTF-8 passes through.
fn json_escaped_len(value: &str) -> usize {
    value
        .bytes()
        .map(|byte| match byte {
            b'"' | b'\\' => 2,
            0x08 | 0x09 | 0x0a | 0x0c | 0x0d => 2,
            0x00..=0x1f => 6,
            _ => 1,
        })
        .sum()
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
    max_age: Duration,
}

impl Symbolicator {
    /// Creates a symbolicator whose accounted cache bytes stay within `budget`.
    /// Parsed maps expire after [`CACHE_MAX_AGE`].
    pub fn new(budget: usize, metrics: Metrics) -> Self {
        Self {
            entries: LinkedList::new(),
            budget,
            used: 0,
            metrics,
            max_age: CACHE_MAX_AGE,
        }
    }
    /// Replaces the age after which a parsed map is reloaded from object
    /// storage. Every constructor defaults to [`CACHE_MAX_AGE`]; a shorter age
    /// lets tests observe expiry without waiting out the production interval.
    #[must_use]
    pub fn with_cache_max_age(mut self, max_age: Duration) -> Self {
        self.max_age = max_age;
        self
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
    /// `budget` is shared by every record of one errors batch; once its output
    /// budget is spent, the record's frames keep their raw fields with
    /// [`Reason::BudgetExhausted`]. Its fetch and parse caps bound the map work
    /// the whole batch may cause; a frame needing work past either cap keeps
    /// its raw fields with [`Reason::WorkExhausted`].
    pub async fn symbolicate(
        &mut self,
        artifacts: &mut impl Artifacts,
        input: ErrorInput<'_>,
        budget: &mut SymbolicationBudget,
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
            let result = if budget.spent() {
                Err(Reason::BudgetExhausted)
            } else {
                self.resolve(artifacts, project, release, raw, file.as_ref(), budget)
                    .await
            };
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
        budget: &mut SymbolicationBudget,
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
        let max_age = self.max_age;
        let mut expired = None;
        if let Some(entry) = cached {
            #[allow(clippy::collapsible_if)]
            if entry.loaded_at.elapsed() < max_age {
                self.metrics.record_symbolication_cache(true);
                let original = lookup(&entry, line, column - 1, budget);
                self.insert_cached(entry);
                return original;
            }
            expired = Some(entry);
        }
        if budget
            .uncached
            .as_ref()
            .is_some_and(|entry| entry.key == key && entry.loaded_at.elapsed() < max_age)
        {
            self.metrics.record_symbolication_cache(true);
            let entry = budget.uncached.take().expect("matching uncached entry");
            let original = lookup(&entry, line, column - 1, budget);
            budget.uncached = Some(entry);
            return original;
        }
        if budget
            .uncached
            .as_ref()
            .is_some_and(|entry| entry.loaded_at.elapsed() >= max_age)
        {
            budget.uncached = None;
        }
        if let Some(reason) = budget.failures.get(&key) {
            self.metrics.record_symbolication_cache(true);
            return Err(*reason);
        }
        if budget.fetches >= MAX_MAP_FETCHES_PER_BATCH || budget.parses >= MAX_MAP_PARSES_PER_BATCH
        {
            self.metrics.record_symbolication_cache(false);
            // A cap-spent frame must not drop another tenant's expired map.
            if let Some(entry) = expired {
                self.insert_cached(entry);
            }
            return Err(Reason::WorkExhausted);
        }
        self.metrics.record_symbolication_cache(false);
        // The reload below replaces the expired entry. Leaving it in the LRU
        // would add a duplicate key that is found first and reloads again.
        let _ = expired.take();
        let loaded_at = Instant::now();
        budget.fetches += 1;
        if let Err(reason) = artifacts.load_map(&key, MAX_MAP_BYTES).await {
            budget.failures.insert(key, reason);
            return Err(reason);
        }
        let bytes = match artifacts.map(&key, MAX_MAP_BYTES) {
            Ok(bytes) => bytes,
            Err(reason) => {
                budget.failures.insert(key, reason);
                return Err(reason);
            }
        };
        if bytes.len() > MAX_MAP_BYTES {
            budget.failures.insert(key, Reason::OversizedMap);
            return Err(Reason::OversizedMap);
        }
        // A previous uncached entry would sit beside this parse's measured peak;
        // drop it first. The slot is refilled below if this entry is oversized.
        budget.uncached = None;
        budget.parses += 1;
        let mut entry = match parse(key.clone(), bytes) {
            Ok(entry) => entry,
            Err(reason) => {
                budget.failures.insert(key, reason);
                return Err(reason);
            }
        };
        entry.loaded_at = loaded_at;
        let original = lookup(&entry, line, column - 1, budget);
        if entry.bytes <= self.budget {
            self.insert_cached(entry);
        } else {
            budget.uncached = Some(entry);
        }
        original
    }

    /// Puts a parsed entry in the LRU, evicting older entries until it fits.
    fn insert_cached(&mut self, entry: Entry) {
        debug_assert!(entry.bytes <= self.budget);
        while entry.bytes > self.budget - self.used {
            let evicted = self.entries.pop_front().expect("budget holds an entry");
            self.used -= evicted.bytes;
        }
        self.used += entry.bytes;
        self.entries.push_back(entry);
    }
}

fn http_url(value: &str) -> Result<Url, Reason> {
    Url::parse(value)
        .ok()
        .filter(|u| matches!(u.scheme(), "http" | "https") && u.host_str().is_some())
        .ok_or(Reason::InvalidUrl)
}

fn parse(key: String, bytes: &[u8]) -> Result<Entry, Reason> {
    // Before `from_slice`, which reserves a `RawToken` per separator and decodes
    // every element.
    check_map_elements(bytes)?;
    let mut map = sourcemap::SourceMap::from_slice(bytes).map_err(|_| Reason::InvalidMap)?;
    // The separator budget bounds what `from_slice` reserves, but a map whose
    // lines carry no empty segment holds one more mapping than separators, so
    // the decoded token count is checked here, before collection.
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

/// Rejects a body over one of its three budgets, and any body that is an index
/// or Hermes map, before `SourceMap::from_slice` decodes it.
///
/// The budgets are charged while the body is walked, never built:
/// - [`MAX_MAP_ELEMENTS`]: array elements and object members outside `mappings`;
/// - [`MAX_MAP_TOKENS`]: `,` and `;` separators in the top-level `mappings`;
/// - [`MAX_OWNED_STRING_BYTES`]: bytes of the strings sourcemap copies, which are
///   `sourceRoot`, `sources`, `names`, `sourcesContent`, `mappings`, `file`,
///   `rangeMappings` and `x_metro_module_paths`, and the product of the
///   `sourceRoot` length and the `sources` count, because sourcemap prefixes
///   every relative source with the root before `parse` can clear it.
///
/// sourcemap 9.3.2's `decode_regular` reserves `matches(',' or ';').count() + 10`
/// `RawToken`s (28 bytes) before any segment is validated, and its serde pass
/// copies every string it keeps. Unknown values are skipped without copies, and
/// the typed keys are checked by type before the parser quotes them in an error.
/// This reads the
/// body with serde_json, the JSON layer sourcemap uses, so the key `mappings`
/// and its escapes mean what the decoder reads. The walk stops as soon as a
/// budget is passed.
///
/// A non-null `sections` makes sourcemap decode each nested map with
/// `decode_regular`, and a non-null `x_facebook_sources` decodes its nested
/// mappings with `decode_hermes`. Both keys are rejected where they appear,
/// before any nested value is walked.
///
/// The keys sourcemap types as a number, arrays of numbers or a debug ID
/// (`version`, `ignoreList`, `x_facebook_offsets`, `debugId` and `debug_id`) are
/// checked by type here, because its error text quotes the offending value in
/// full. Their array elements still cost element units. A body whose first
/// non-whitespace byte is not `{` is `InvalidMap` before the walk, so a root string
/// is never quoted into an error.
fn check_map_elements(bytes: &[u8]) -> Result<(), Reason> {
    let mut budget = Budget::default();
    let body = strip_junk_header(bytes);
    if !body
        .iter()
        .find(|byte| !byte.is_ascii_whitespace())
        .is_some_and(|byte| *byte == b'{')
    {
        return Err(Reason::InvalidMap);
    }
    let parsed =
        serde_json::Deserializer::from_slice(body).deserialize_map(RootVisitor(&mut budget));
    if budget.elements > MAX_MAP_ELEMENTS
        || budget.separators > MAX_MAP_TOKENS
        || budget.string_bytes > MAX_OWNED_STRING_BYTES
        || budget.root_bytes.saturating_mul(budget.sources_count) > MAX_OWNED_STRING_BYTES
    {
        return Err(Reason::OversizedMap);
    }
    parsed.map_err(|_| Reason::InvalidMap)
}

/// What one body has spent so far. A counter may pass its cap by one unit
/// before the walk stops, so the caller compares it against the cap.
#[derive(Default)]
struct Budget {
    /// Array elements and object members outside `mappings`.
    elements: usize,
    /// `,` and `;` separators in the top-level `mappings`.
    separators: usize,
    /// Bytes of owned strings: `sourceRoot`, `sources`, `names`,
    /// `sourcesContent` and `mappings`.
    string_bytes: usize,
    /// Bytes of `sourceRoot`, and the number of `sources` elements. sourcemap
    /// prefixes every relative source with the root before `parse` can clear
    /// it, so their product is bounded too.
    root_bytes: usize,
    sources_count: usize,
}

/// Keys whose values this pass charges or types. Each may appear at most once: a
/// repeat would be charged twice while sourcemap keeps one value.
const CHARGED_KEYS: [&str; 13] = [
    "mappings",
    "sourceRoot",
    "sources",
    "names",
    "sourcesContent",
    "file",
    "rangeMappings",
    "x_metro_module_paths",
    "version",
    "ignoreList",
    "x_facebook_offsets",
    "debugId",
    "debug_id",
];

/// Walks the top-level object. Every member costs an element unit. `mappings`,
/// `sourceRoot` and `sources` have their own seeds, `names` and `file` take scalars
/// only ([`NamesValue`], [`Scalar`]), `sourcesContent`, `rangeMappings` and
/// `x_metro_module_paths` are owned strings, and `sections` and `x_facebook_sources`
/// must be null. Any other member is walked by [`Element`].
struct RootVisitor<'a>(&'a mut Budget);

impl<'de> Visitor<'de> for RootVisitor<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a source map object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let budget = self.0;
        let mut seen = [false; CHARGED_KEYS.len()];
        while let Some(key) = map.next_key::<Cow<'de, str>>()? {
            spend::<A::Error>(&mut budget.elements, 1, MAX_MAP_ELEMENTS)?;
            let repeated = CHARGED_KEYS
                .iter()
                .position(|charged| *charged == &*key)
                .is_some_and(|index| std::mem::replace(&mut seen[index], true));
            if repeated {
                return Err(de::Error::custom("repeated charged key"));
            }
            match &*key {
                "mappings" => map.next_value_seed(MappingsValue(&mut *budget))?,
                "sourceRoot" => map.next_value_seed(RootValue(&mut *budget))?,
                "sources" => map.next_value_seed(SourcesValue(&mut *budget))?,
                "names" => map.next_value_seed(NamesValue(&mut *budget))?,
                "file" => map.next_value_seed(Scalar(&mut *budget))?,
                "sourcesContent" | "rangeMappings" | "x_metro_module_paths" => map
                    .next_value_seed(Element {
                        budget: &mut *budget,
                        owned: true,
                    })?,
                "sections" | "x_facebook_sources" => map.next_value_seed(MustBeNull)?,
                "version" => map.next_value_seed(NumberValue)?,
                "ignoreList" | "x_facebook_offsets" => {
                    map.next_value_seed(NumbersValue(&mut *budget))?
                }
                "debugId" | "debug_id" => map.next_value_seed(DebugIdValue)?,
                _ => map.next_value_seed(Element {
                    budget: &mut *budget,
                    owned: false,
                })?,
            }
        }
        Ok(())
    }
}

/// Adds `units` to `total` and fails once it passes `cap`, so the walk stops at
/// the first excess unit.
fn spend<E: de::Error>(total: &mut usize, units: usize, cap: usize) -> Result<(), E> {
    *total = total.saturating_add(units);
    if *total > cap {
        return Err(E::custom("map budget exceeded"));
    }
    Ok(())
}

/// sourcemap 9.3.2 collects every field of a segment before it checks the count,
/// so a segment with any count but 1, 4 or 5 is rejected here instead, which
/// bounds that list to five fields. Empty segments are skipped, as the decoder
/// skips them.
fn check_segment<E: de::Error>(bytes: usize, fields: usize) -> Result<(), E> {
    if bytes > 0 && !matches!(fields, 1 | 4 | 5) {
        return Err(E::custom("mapping segments have 1, 4 or 5 fields"));
    }
    Ok(())
}

/// Text one number takes once sourcemap copies it. `names` numbers become strings
/// (`num.to_string()` in sourcemap 9.3.2's decoder), and serde_json writes the
/// longest i64, u64 or f64 in 24 bytes, such as `-1.7976931348623157e308`.
const MAX_NUMBER_TEXT_BYTES: usize = 24;
/// Longest text a debug ID can have (`debugId`, `debug_id`); anything longer is
/// rejected before sourcemap can quote it in an error.
const MAX_DEBUG_ID_BYTES: usize = 36;

/// Charges a number of an owned field its text, `MAX_NUMBER_TEXT_BYTES` at most.
fn charge_number<E: de::Error>(budget: &mut Budget, owned: bool) -> Result<(), E> {
    if owned {
        spend(
            &mut budget.string_bytes,
            MAX_NUMBER_TEXT_BYTES,
            MAX_OWNED_STRING_BYTES,
        )
    } else {
        Ok(())
    }
}

/// Any JSON value, walked without being built. Each array element and object
/// member at any depth costs an element unit. A string costs its bytes against
/// the string budget only when `owned`, that is, when sourcemap copies it.
struct Element<'a> {
    budget: &'a mut Budget,
    owned: bool,
}

impl<'de> DeserializeSeed<'de> for Element<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Element<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<(), E> {
        Ok(())
    }

    fn visit_i64<E: de::Error>(self, _: i64) -> Result<(), E> {
        charge_number(self.budget, self.owned)
    }

    fn visit_u64<E: de::Error>(self, _: u64) -> Result<(), E> {
        charge_number(self.budget, self.owned)
    }

    fn visit_f64<E: de::Error>(self, _: f64) -> Result<(), E> {
        charge_number(self.budget, self.owned)
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<(), E> {
        if self.owned {
            spend(
                &mut self.budget.string_bytes,
                value.len(),
                MAX_OWNED_STRING_BYTES,
            )
        } else {
            Ok(())
        }
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_none<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_some<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        let Element { budget, owned } = self;
        while seq
            .next_element_seed(Element {
                budget: &mut *budget,
                owned,
            })?
            .is_some()
        {
            spend::<A::Error>(&mut budget.elements, 1, MAX_MAP_ELEMENTS)?;
        }
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let Element { budget, owned } = self;
        while map.next_key::<IgnoredAny>()?.is_some() {
            spend::<A::Error>(&mut budget.elements, 1, MAX_MAP_ELEMENTS)?;
            map.next_value_seed(Element {
                budget: &mut *budget,
                owned,
            })?;
        }
        Ok(())
    }
}

/// The `names` value: an array of [`Scalar`]s, each costing an element unit. `null`
/// reads as no names.
struct NamesValue<'a>(&'a mut Budget);

impl<'de> DeserializeSeed<'de> for NamesValue<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for NamesValue<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a names array")
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<(), E> {
        Err(E::custom("names is not a string"))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        let budget = self.0;
        while seq.next_element_seed(Scalar(&mut *budget))?.is_some() {
            spend::<A::Error>(&mut budget.elements, 1, MAX_MAP_ELEMENTS)?;
        }
        Ok(())
    }
}

/// A scalar that sourcemap keeps in a `Value`-typed field: `file`, and each element
/// of `names`. sourcemap copies its text, so a string or a number's text is charged
/// to the owned budget, while null and booleans cost nothing. An array or object is
/// rejected: sourcemap would build a serde_json tree for it, a map node per object,
/// outside every budget.
struct Scalar<'a>(&'a mut Budget);

impl<'de> DeserializeSeed<'de> for Scalar<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Scalar<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a scalar JSON value")
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<(), E> {
        Ok(())
    }

    fn visit_i64<E: de::Error>(self, _: i64) -> Result<(), E> {
        charge_number(self.0, true)
    }

    fn visit_u64<E: de::Error>(self, _: u64) -> Result<(), E> {
        charge_number(self.0, true)
    }

    fn visit_f64<E: de::Error>(self, _: f64) -> Result<(), E> {
        charge_number(self.0, true)
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<(), E> {
        spend(
            &mut self.0.string_bytes,
            value.len(),
            MAX_OWNED_STRING_BYTES,
        )
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_none<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_some<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

/// The `version` value: sourcemap types it as a number. Its error text quotes the
/// value it was given, so a string is rejected here with a short message instead of
/// being escaped into an error.
struct NumberValue;

impl<'de> DeserializeSeed<'de> for NumberValue {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for NumberValue {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a number")
    }

    fn visit_i64<E: de::Error>(self, _: i64) -> Result<(), E> {
        Ok(())
    }

    fn visit_u64<E: de::Error>(self, _: u64) -> Result<(), E> {
        Ok(())
    }

    fn visit_f64<E: de::Error>(self, _: f64) -> Result<(), E> {
        Ok(())
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<(), E> {
        Err(E::custom("a number is not a string"))
    }
}

/// An array of numbers, or nulls, for `ignoreList` and `x_facebook_offsets`. `null`
/// reads as none.
struct NumbersValue<'a>(&'a mut Budget);

impl<'de> DeserializeSeed<'de> for NumbersValue<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for NumbersValue<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("an array of numbers")
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        let budget = self.0;
        while seq.next_element_seed(NumberValue)?.is_some() {
            spend::<A::Error>(&mut budget.elements, 1, MAX_MAP_ELEMENTS)?;
        }
        Ok(())
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<(), E> {
        Err(E::custom("an array of numbers is not a string"))
    }
}

/// A debug ID string for `debugId` and `debug_id`. sourcemap keeps only a short form
/// and quotes anything longer in its error, so the length is bounded before it sees
/// the value.
struct DebugIdValue;

impl<'de> DeserializeSeed<'de> for DebugIdValue {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for DebugIdValue {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a debug ID string")
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<(), E> {
        if value.len() <= MAX_DEBUG_ID_BYTES {
            Ok(())
        } else {
            Err(E::custom("a debug ID is at most 36 bytes"))
        }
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

    fn visit_str<E: de::Error>(self, _: &str) -> Result<(), E> {
        Err(E::custom("this value is not a string"))
    }
}

/// The `sourceRoot` value: its bytes are owned, and its length is recorded so
/// the per-source prefix copies can be bounded. `null` reads as no root.
struct RootValue<'a>(&'a mut Budget);

impl<'de> DeserializeSeed<'de> for RootValue<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for RootValue<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a sourceRoot string")
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<(), E> {
        let budget = self.0;
        budget.root_bytes = value.len();
        spend(
            &mut budget.string_bytes,
            value.len(),
            MAX_OWNED_STRING_BYTES,
        )
    }
}

/// The `sources` value: each element is an owned string and counts towards the
/// `sourceRoot` prefix bound. `null` reads as no sources.
struct SourcesValue<'a>(&'a mut Budget);

impl<'de> DeserializeSeed<'de> for SourcesValue<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for SourcesValue<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a sources array")
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<(), E> {
        Err(E::custom("sources is not a string"))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        let budget = self.0;
        while seq
            .next_element_seed(Element {
                budget: &mut *budget,
                owned: true,
            })?
            .is_some()
        {
            budget.sources_count += 1;
            spend::<A::Error>(&mut budget.elements, 1, MAX_MAP_ELEMENTS)?;
        }
        Ok(())
    }
}

/// The `mappings` value. Its bytes are owned, and each `,` and `;` separator
/// costs a unit of the token budget. Each segment must have 1, 4 or 5 fields.
/// `null` reads as empty; anything else fails the decode anyway.
struct MappingsValue<'a>(&'a mut Budget);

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
        let budget = self.0;
        spend::<E>(
            &mut budget.string_bytes,
            value.len(),
            MAX_OWNED_STRING_BYTES,
        )?;
        let mut separators = 0usize;
        let (mut segment_bytes, mut fields) = (0usize, 0usize);
        for byte in value.bytes() {
            if matches!(byte, b',' | b';') {
                separators += 1;
                check_segment::<E>(segment_bytes, fields)?;
                (segment_bytes, fields) = (0, 0);
            } else {
                segment_bytes += 1;
                // sourcemap counts a field per byte below 32 in its base64
                // table: `A` to `Z` and `a` to `f`.
                fields += usize::from(matches!(byte, b'A'..=b'Z' | b'a'..=b'f'));
            }
        }
        check_segment::<E>(segment_bytes, fields)?;
        spend(&mut budget.separators, separators, MAX_MAP_TOKENS)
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

fn lookup(
    entry: &Entry,
    line: u32,
    column: u32,
    budget: &mut SymbolicationBudget,
) -> Result<Original, Reason> {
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
        .map_or(Err(Reason::NoMapping), |token| {
            entry.original(token, budget)
        })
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
        DEFAULT_CACHE_BYTES, Frame, IngestedStackFrame, MAX_MAP_BYTES, MAX_MAP_ELEMENTS,
        MAX_MAP_TOKENS, MAX_OWNED_STRING_BYTES, Reason, SymbolicationBudget, check_map_elements,
        fingerprint, parse,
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

    /// `separators` `,` separators between `separators + 1` one-field segments
    /// (`A,A,...`). sourcemap 9.3.2 accepts them and reserves a `RawToken` per
    /// separator before it validates anything else.
    fn segments(separators: usize) -> String {
        let mut text = "A,".repeat(separators);
        text.push('A');
        text
    }

    /// The acceptance boundary: `MAX_MAP_TOKENS + 1` mappings on one line carry
    /// only `MAX_MAP_TOKENS` separators, so the decoded token count, not the
    /// separator budget, is what rejects them, before collection.
    #[test]
    fn parse_rejects_maps_over_token_cap() {
        let bytes = map_with_tokens(MAX_MAP_TOKENS + 1);
        assert!(bytes.len() < MAX_MAP_BYTES, "the map fits the raw byte cap");
        assert_eq!(
            parse("sourcemaps/p/r/assets/app.js.map".into(), &bytes).err(),
            Some(Reason::OversizedMap)
        );
    }

    /// Exactly `MAX_MAP_TOKENS` mappings parse: the cap is not off by one.
    #[test]
    fn parse_accepts_exactly_the_token_cap() {
        let bytes = map_with_tokens(MAX_MAP_TOKENS);
        assert!(parse("sourcemaps/p/r/assets/app.js.map".into(), &bytes).is_ok());
    }

    /// The pre-pass counts separators only: exactly `MAX_MAP_TOKENS` of them
    /// pass and one more does not, whatever the mapping count.
    #[test]
    fn separator_budget_accepts_exactly_the_cap() {
        let at_cap = format!(
            r#"{{"version":3,"mappings":"{}"}}"#,
            segments(MAX_MAP_TOKENS)
        );
        assert_eq!(check_map_elements(at_cap.as_bytes()), Ok(()));
        let over = format!(
            r#"{{"version":3,"mappings":"{}"}}"#,
            segments(MAX_MAP_TOKENS + 1)
        );
        assert_eq!(
            check_map_elements(over.as_bytes()),
            Err(Reason::OversizedMap)
        );
    }

    /// Unknown values count at any depth. Three root members, two elements of
    /// `x` plus `pad` zeros, two elements of `[0,0]`, two members of the object
    /// and one element of `[0]` make `pad + 10` units. `mappings` has no
    /// separators, so only the element budget moves.
    #[test]
    fn element_check_counts_nested_values() {
        let body = |pad: usize| {
            format!(
                r#"{{"version":3,"x":[[0,0],{{"a":0,"b":[0]}}{}],"mappings":"AAAA"}}"#,
                ",0".repeat(pad)
            )
        };
        assert_eq!(
            check_map_elements(body(MAX_MAP_ELEMENTS - 10).as_bytes()),
            Ok(())
        );
        assert_eq!(
            check_map_elements(body(MAX_MAP_ELEMENTS - 9).as_bytes()),
            Err(Reason::OversizedMap)
        );
    }

    /// `names` is an array like any other: each element costs a unit, so
    /// `MAX + 1` empty names are over the budget with no mappings at all.
    #[test]
    fn element_check_counts_array_elements() {
        let names = vec![r#""""#; MAX_MAP_ELEMENTS + 1].join(",");
        let bytes = format!(r#"{{"version":3,"names":[{names}],"mappings":""}}"#);
        assert!(bytes.len() < MAX_MAP_BYTES, "the map fits the raw byte cap");
        assert_eq!(
            check_map_elements(bytes.as_bytes()),
            Err(Reason::OversizedMap)
        );
    }

    /// The key is read after JSON unescaping, as the decoder reads it, so an
    /// escaped spelling of `mappings` is counted too.
    #[test]
    fn element_check_counts_an_escaped_mappings_key() {
        let bytes = format!(
            r#"{{"version":3,"\u006dappings":"{}"}}"#,
            segments(MAX_MAP_TOKENS + 1)
        );
        assert_eq!(
            check_map_elements(bytes.as_bytes()),
            Err(Reason::OversizedMap)
        );
    }

    /// Separators in other values are not `mappings` separators: a
    /// `sourcesContent` string full of them is one element.
    #[test]
    fn element_check_ignores_separators_in_other_values() {
        let commas = ",".repeat(MAX_MAP_TOKENS + 5);
        let bytes = format!(
            r#"{{"version":3,"sourcesContent":["{commas}"],"names":[],"mappings":"AAAA"}}"#
        );
        assert_eq!(check_map_elements(bytes.as_bytes()), Ok(()));
    }

    /// Escaped quotes and backslashes, and brackets inside a string, must not
    /// move the count out of step with the decoder.
    #[test]
    fn element_check_stays_in_step_across_escapes_and_brackets() {
        let bytes = format!(
            r#"{{"version":3,"sourcesContent":["x\\\"]}}\\"],"names":[],"mappings":"{}"}}"#,
            segments(MAX_MAP_TOKENS + 1)
        );
        assert_eq!(
            check_map_elements(bytes.as_bytes()),
            Err(Reason::OversizedMap)
        );
    }

    /// A non-null `sections` is an index map. sourcemap would decode the nested
    /// `mappings` before rejecting the body, so the check rejects it at the key.
    #[test]
    fn element_check_rejects_index_maps_before_decode() {
        let nested = segments(MAX_MAP_ELEMENTS + 2);
        let bytes = format!(
            r#"{{"version":3,"sections":[{{"offset":{{"line":0,"column":0}},"map":{{"version":3,"sources":["a.js"],"names":[],"mappings":"{nested}"}}}}]}}"#
        );
        assert_eq!(
            check_map_elements(bytes.as_bytes()),
            Err(Reason::InvalidMap)
        );
    }

    /// A non-null `x_facebook_sources` is a Hermes map; its nested mappings are
    /// decoded per segment before sourcemap rejects the body.
    #[test]
    fn element_check_rejects_hermes_maps_before_decode() {
        let bytes = r#"{"version":3,"sources":["a.js"],"names":[],"mappings":"AAAA","x_facebook_sources":[[{"names":[],"mappings":"A"}]]}"#;
        assert_eq!(
            check_map_elements(bytes.as_bytes()),
            Err(Reason::InvalidMap)
        );
    }

    /// `null` index and Hermes fields are ordinary: sourcemap decodes the body as
    /// a regular map, so the check accepts it and `parse` succeeds.
    #[test]
    fn element_check_accepts_null_index_and_hermes_fields() {
        let bytes = r#"{"version":3,"sources":["a.js"],"names":[],"sections":null,"x_facebook_sources":null,"mappings":"AAAA"}"#;
        assert_eq!(check_map_elements(bytes.as_bytes()), Ok(()));
        assert!(parse("sourcemaps/p/r/assets/app.js.map".into(), bytes.as_bytes()).is_ok());
    }

    /// sourcemap accepts segments with 1, 4 or 5 fields and skips empty ones. Any
    /// other field count fails its decode, so the check rejects it first.
    #[test]
    fn element_check_limits_segment_fields() {
        for mappings in ["A", "AAAA", "AAAAA", "A,,AAAA;;AAAAA"] {
            let bytes = format!(r#"{{"version":3,"mappings":"{mappings}"}}"#);
            assert_eq!(check_map_elements(bytes.as_bytes()), Ok(()), "{mappings}");
        }
        let long = "A".repeat(1 << 20);
        for mappings in ["AA", "AAA", "AAAAAA", "AAAAAA,A", "!", long.as_str()] {
            let bytes = format!(r#"{{"version":3,"mappings":"{mappings}"}}"#);
            assert_eq!(
                check_map_elements(bytes.as_bytes()),
                Err(Reason::InvalidMap),
                "{mappings:.12}"
            );
        }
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

    /// `names` holds half the element budget and `mappings` is empty, so no token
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
        let bytes = map_with_unused_names(MAX_MAP_ELEMENTS / 2);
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
    /// parser's prefixed copy of every source (the root times 128) dominates
    /// memory while the root itself stays small.
    fn map_with_bloated_source_root() -> Vec<u8> {
        let root = "x".repeat(32_768);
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
        let original = entry
            .original(&entry.tokens[0], &mut SymbolicationBudget::new(usize::MAX))
            .expect("mapped");
        assert_eq!(original.source, format!("{}/app.js", "x".repeat(32_768)));
        assert_eq!((original.line, original.column), (1, 1));
        assert!(original.function.is_none());
        // The root is retained once, not once per source.
        assert!(
            entry.bytes < 32_768 + 4096,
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
            let original = entry
                .original(&entry.tokens[0], &mut SymbolicationBudget::new(usize::MAX))
                .expect("mapped");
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

    /// A map of `MAX_MAP_TOKENS` tokens (about 2.9 MB of raw text) flattens to more than the
    /// cache budget. It resolves and is used once, not cached.
    #[test]
    fn oversized_entries_are_used_once() {
        let bytes = map_with_tokens(MAX_MAP_TOKENS);
        assert!(bytes.len() < MAX_MAP_BYTES, "the map fits the raw byte cap");
        let entry = parse("sourcemaps/p/r/assets/app.js.map".into(), &bytes)
            .expect("oversized entries still resolve");
        assert!(entry.bytes > DEFAULT_CACHE_BYTES);
        let original = entry
            .original(&entry.tokens[0], &mut SymbolicationBudget::new(usize::MAX))
            .expect("mapped");
        assert_eq!(original.source, "src/app.js");
    }

    /// Owned strings share one budget. A `sources` entry that fills it passes;
    /// one more byte is `OversizedMap` before sourcemap copies it.
    #[test]
    fn owned_string_check_bounds_copied_text() {
        let body = |len: usize| {
            format!(
                r#"{{"version":3,"sources":["{}"],"mappings":""}}"#,
                "s".repeat(len)
            )
        };
        assert_eq!(
            check_map_elements(body(MAX_OWNED_STRING_BYTES).as_bytes()),
            Ok(())
        );
        assert_eq!(
            check_map_elements(body(MAX_OWNED_STRING_BYTES + 1).as_bytes()),
            Err(Reason::OversizedMap)
        );
    }

    /// sourcemap prefixes every relative source with `sourceRoot` before `parse`
    /// can clear it, so a root that fits can still overflow when multiplied by
    /// the sources count.
    #[test]
    fn owned_string_check_bounds_root_prefix_copies() {
        let body = |root: usize, sources: usize| {
            let list = vec![r#""a""#; sources].join(",");
            format!(
                r#"{{"version":3,"sourceRoot":"{}","sources":[{list}],"mappings":""}}"#,
                "r".repeat(root)
            )
        };
        // 1,024 sources times a 4,096-byte root is exactly the string budget.
        assert_eq!(check_map_elements(body(4096, 1024).as_bytes()), Ok(()));
        assert_eq!(
            check_map_elements(body(4097, 1024).as_bytes()),
            Err(Reason::OversizedMap)
        );
    }

    /// `file`, `rangeMappings` and `x_metro_module_paths` are copied by sourcemap
    /// too, so they count against the same owned-string budget.
    #[test]
    fn owned_string_check_counts_file_and_metro_paths() {
        let file = |len: usize| {
            format!(
                r#"{{"version":3,"file":"{}","mappings":""}}"#,
                "f".repeat(len)
            )
        };
        assert_eq!(
            check_map_elements(file(MAX_OWNED_STRING_BYTES).as_bytes()),
            Ok(())
        );
        assert_eq!(
            check_map_elements(file(MAX_OWNED_STRING_BYTES + 1).as_bytes()),
            Err(Reason::OversizedMap)
        );
        let metro = |len: usize| {
            format!(
                r#"{{"version":3,"x_metro_module_paths":["{}"],"mappings":""}}"#,
                "m".repeat(len)
            )
        };
        assert_eq!(
            check_map_elements(metro(MAX_OWNED_STRING_BYTES).as_bytes()),
            Ok(())
        );
        assert_eq!(
            check_map_elements(metro(MAX_OWNED_STRING_BYTES + 1).as_bytes()),
            Err(Reason::OversizedMap)
        );
    }

    /// `names` numbers become text in sourcemap, so each costs `MAX_NUMBER_TEXT_BYTES`
    /// of the owned budget. 149,990 of them, the most the element budget allows beside
    /// the root members, fill the budget to its last byte.
    #[test]
    fn owned_string_check_charges_numeric_names() {
        let numbers = vec!["-1.7976931348623157e308"; 149_990].join(",");
        let body = |file: usize| {
            format!(
                r#"{{"version":3,"file":"{}","names":[{numbers}],"mappings":""}}"#,
                "f".repeat(file)
            )
        };
        let fits = MAX_OWNED_STRING_BYTES - 149_990 * super::MAX_NUMBER_TEXT_BYTES;
        assert_eq!(check_map_elements(body(fits).as_bytes()), Ok(()));
        assert_eq!(
            check_map_elements(body(fits + 1).as_bytes()),
            Err(Reason::OversizedMap)
        );
    }

    /// `names` elements and `file` hold scalars in sourcemap. An object or array there
    /// would become a serde_json tree outside every budget, so it is `InvalidMap`.
    #[test]
    fn names_and_file_take_scalars_only() {
        for body in [
            r#"{"version":3,"names":[{"":null}],"mappings":""}"#,
            r#"{"version":3,"names":[[1]],"mappings":""}"#,
            r#"{"version":3,"file":{"a":1},"mappings":""}"#,
            r#"{"version":3,"file":["x"],"mappings":""}"#,
        ] {
            assert_eq!(
                check_map_elements(body.as_bytes()),
                Err(Reason::InvalidMap),
                "{body}"
            );
        }
        let scalars = r#"{"file":"f","names":["a",1,null,true],"mappings":""}"#;
        assert_eq!(check_map_elements(scalars.as_bytes()), Ok(()));
    }

    /// A repeated charged key is `InvalidMap`: the budget would count both values
    /// while sourcemap keeps one.
    #[test]
    fn repeated_charged_key_is_invalid() {
        let body = r#"{"sourceRoot":"src","sourceRoot":"","sources":[],"mappings":""}"#;
        assert_eq!(check_map_elements(body.as_bytes()), Err(Reason::InvalidMap));
    }

    /// sourcemap copies the root once per source, so the product bound rejects a root
    /// that fills the whole owned budget beside 149,990 sources.
    #[test]
    fn root_times_sources_bounds_prefix_copies() {
        let root = "r".repeat(MAX_OWNED_STRING_BYTES);
        let sources = vec![r#""""#; 149_990].join(",");
        let body =
            format!(r#"{{"version":3,"sourceRoot":"{root}","sources":[{sources}],"mappings":""}}"#);
        assert_eq!(
            check_map_elements(body.as_bytes()),
            Err(Reason::OversizedMap)
        );
    }

    /// sourcemap types these keys, and its error text quotes the value it was given.
    /// A string there is rejected here with a short message, so a 16 MiB string is
    /// never escaped into an error by either pass.
    #[test]
    fn typed_keys_reject_strings() {
        let long = "s".repeat(1024);
        let body = format!(r#"{{"version":"{long}","mappings":""}}"#);
        assert_eq!(check_map_elements(body.as_bytes()), Err(Reason::InvalidMap));
        for key in ["ignoreList", "x_facebook_offsets", "debugId", "debug_id"] {
            let body = format!(r#"{{"version":3,"{key}":"{long}","mappings":""}}"#);
            assert_eq!(
                check_map_elements(body.as_bytes()),
                Err(Reason::InvalidMap),
                "{key}"
            );
        }
        let ok = r#"{"version":3,"ignoreList":[0,2],"debugId":"00000000-0000-0000-0000-000000000000","mappings":""}"#;
        assert_eq!(check_map_elements(ok.as_bytes()), Ok(()));
    }

    /// A typed array still costs element units, so a huge `ignoreList` cannot make
    /// the parser build an unbounded vector of numbers.
    #[test]
    fn typed_arrays_still_cost_elements() {
        let zeros = "0,".repeat(MAX_MAP_ELEMENTS + 1);
        let body = format!(r#"{{"version":3,"ignoreList":[{zeros}],"mappings":""}}"#);
        assert_eq!(
            check_map_elements(body.as_bytes()),
            Err(Reason::OversizedMap)
        );
    }

    /// A root that is not an object would make serde_json quote it in its
    /// `invalid_type` error, so the walk requires `{` first.
    #[test]
    fn root_must_be_an_object() {
        for body in [
            r#""a string""#,
            "[1,2]",
            "3",
            "null",
            ")]}'\n\"a string\"",
            "  \n\t \"a string\"",
        ] {
            assert_eq!(check_map_elements(body.as_bytes()), Err(Reason::InvalidMap));
        }
        assert_eq!(
            check_map_elements(r#"{"version":3,"mappings":""}"#.as_bytes()),
            Ok(())
        );
    }
}

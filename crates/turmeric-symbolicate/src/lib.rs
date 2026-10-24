//! Local-artifact symbolication; no URL is ever fetched and failures are row data.
//!
//! Coordinates: SDK input and output lines/columns are one-based. Source map
//! tokens are zero-based for both axes; subtract one on lookup, add one on output.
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
//! It retains flattened parsed tokens, not source contents or the parser's map.
//! Accounted bytes include entry/key storage and all vector/string capacities.
//! Oversized entries are used once but never cached; zero disables caching.
//! Raw input is capped at 16 MiB before parsing. Transient parser allocations
//! are not part of the retained-cache budget. Only regular v3 maps are supported;
//! indexed/Hermes maps remain raw. Call `clear` after replacing uploaded artifacts
//! (or create a new symbolicator); cached entries otherwise live until eviction.
//!
//! Workers can preload bounded artifact bytes asynchronously, implement
//! [`Artifacts`] over that snapshot, and serialize [`SymbolicatedError`] directly
//! into their error-row payload. Storage failures must be returned as `Unavailable`,
//! absence as `MissingMap`. This crate intentionally does not wire a worker.

use std::{collections::LinkedList, mem::size_of, sync::LazyLock, time::Instant};
use regex::Regex;
use serde::Serialize;
use sha2::{Digest, Sha256};
use turmeric_objects::sourcemap_key;
use turmeric_protocol::ingested::IngestedStackFrame;
use turmeric_telemetry::Metrics;
use url::Url;

pub const MAX_MAP_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_CACHE_BYTES: usize = 8 * 1024 * 1024;

/// Only stored bytes may be returned. Implementations must enforce `limit`
/// during reads, not after allocating an arbitrarily large object.
pub trait Artifacts {
    fn map(&self, key: &str, limit: usize) -> Result<&[u8], Reason>;
    /// Optional directive extracted from an already stored build artifact.
    /// Never obtain it by fetching the client URL. `None` uses upload naming.
    fn source_mapping_url(&self, _project: &str, _release: &str, _file: &str) -> Option<&str> {
        None
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    MissingMap,
    InvalidMap,
    Unavailable,
    OversizedMap,
    InvalidUrl,
    InvalidKey,
    MissingRelease,
    InvalidCoordinates,
    NoMapping,
}

#[derive(Debug, Serialize)]
pub struct Original {
    pub source: String,
    pub function: Option<String>,
    pub line: u32,
    pub column: u32,
}

#[derive(Debug, Serialize)]
pub struct Frame {
    pub raw: IngestedStackFrame,
    pub in_app: bool,
    pub original: Option<Original>,
    pub reason: Option<Reason>,
}

#[derive(Debug, Serialize)]
pub struct SymbolicatedError {
    pub frames: Vec<Frame>,
    pub fingerprint: String,
}

struct Token {
    line: u32,
    column: u32,
    original: Option<Original>,
}
struct Entry {
    key: String,
    tokens: Vec<Token>,
    bytes: usize,
}

/// Borrowed fields from an error record plus its tenant scope.
pub struct ErrorInput<'a> {
    pub project: &'a str,
    pub release: &'a str,
    pub page: &'a str,
    pub exception_type: &'a str,
    pub message: &'a str,
    pub stack: &'a [IngestedStackFrame],
}

pub struct Symbolicator {
    entries: LinkedList<Entry>,
    budget: usize,
    used: usize,
    metrics: Metrics,
}

impl Symbolicator {
    pub fn new(budget: usize, metrics: Metrics) -> Self {
        Self { entries: LinkedList::new(), budget, used: 0, metrics }
    }
    pub fn cache_bytes(&self) -> usize { self.used }
    pub fn clear(&mut self) { self.entries.clear(); self.used = 0; }

    pub fn symbolicate(&mut self, artifacts: &impl Artifacts, input: ErrorInput<'_>) -> SymbolicatedError {
        let ErrorInput { project, release, page, exception_type, message, stack } = input;
        let started = Instant::now();
        let page = http_url(page).ok();
        let frames: Vec<_> = stack.iter().map(|raw| {
            let in_app = http_url(&raw.url).ok().zip(page.as_ref())
                .is_some_and(|(frame, page)| frame.origin() == page.origin());
            let result = self.resolve(artifacts, project, release, raw);
            let (original, reason) = match result {
                Ok(original) => (Some(original), None),
                Err(reason) => (None, Some(reason)),
            };
            Frame { raw: raw.clone(), in_app, original, reason }
        }).collect();
        let fingerprint = fingerprint(exception_type, message, &frames);
        self.metrics.record_symbolication(started.elapsed());
        SymbolicatedError { frames, fingerprint }
    }

    fn resolve(&mut self, artifacts: &impl Artifacts, project: &str, release: &str,
        frame: &IngestedStackFrame) -> Result<Original, Reason> {
        let (line, column) = frame.line.zip(frame.column).filter(|(l,c)| *l > 0 && *c > 0)
            .ok_or(Reason::InvalidCoordinates)?;
        if release.is_empty() { return Err(Reason::MissingRelease); }
        let file = http_url(&frame.url)?;
        let path = match artifacts.source_mapping_url(project, release, &frame.url) {
            Some(directive) => {
                let target = file.join(directive).map_err(|_| Reason::InvalidUrl)?;
                if !matches!(target.scheme(), "http" | "https") { return Err(Reason::InvalidUrl); }
                target.path().trim_start_matches('/').to_owned()
            }
            None => format!("{}.map", file.path().trim_start_matches('/')),
        };
        let key = sourcemap_key(project, release, &path).map_err(|_| Reason::InvalidKey)?;
        let entry = if let Some(index) = self.entries.iter().position(|e| e.key == key) {
            self.metrics.record_symbolication_cache(true);
            let mut suffix = self.entries.split_off(index);
            let entry = suffix.pop_front().expect("existing entry");
            self.entries.append(&mut suffix);
            entry
        } else {
            self.metrics.record_symbolication_cache(false);
            let bytes = artifacts.map(&key, MAX_MAP_BYTES)?;
            if bytes.len() > MAX_MAP_BYTES { return Err(Reason::OversizedMap); }
            parse(key, bytes)?
        };
        let original = lookup(&entry.tokens, line - 1, column - 1);
        if entry.bytes <= self.budget {
            // Removed hits already count toward used; new entries do not.
            self.used = self.entries.iter().map(|e| e.bytes).sum();
            while self.used + entry.bytes > self.budget {
                self.used -= self.entries.pop_front().expect("nonempty cache").bytes;
            }
            self.used += entry.bytes;
            self.entries.push_back(entry);
        }
        original
    }
}

fn http_url(value: &str) -> Result<Url, Reason> {
    Url::parse(value).ok().filter(|u| matches!(u.scheme(), "http" | "https") && u.host_str().is_some())
        .ok_or(Reason::InvalidUrl)
}

fn parse(key: String, bytes: &[u8]) -> Result<Entry, Reason> {
    let map = sourcemap::SourceMap::from_slice(bytes).map_err(|_| Reason::InvalidMap)?;
    let mut tokens: Vec<_> = map.tokens().map(|t| Token {
        line: t.get_dst_line(), column: t.get_dst_col(),
        original: t.get_source().and_then(|source| Some(Original {
            source: source.to_owned(), function: t.get_name().map(str::to_owned),
            line: t.get_src_line().checked_add(1)?, column: t.get_src_col().checked_add(1)?,
        })),
    }).collect();
    tokens.sort_by_key(|t| (t.line, t.column));
    let bytes = size_of::<Entry>() + 2 * size_of::<usize>() + key.capacity() + tokens.capacity() * size_of::<Token>()
        + tokens.iter().filter_map(|t| t.original.as_ref()).map(|o|
            o.source.capacity() + o.function.as_ref().map_or(0, String::capacity)).sum::<usize>();
    Ok(Entry { key, tokens, bytes })
}

fn lookup(tokens: &[Token], line: u32, column: u32) -> Result<Original, Reason> {
    let index = tokens.partition_point(|t| (t.line, t.column) <= (line, column));
    let token = index.checked_sub(1).and_then(|i| tokens.get(i))
        .filter(|t| t.line == line).ok_or(Reason::NoMapping)?;
    let o = token.original.as_ref().ok_or(Reason::NoMapping)?;
    Ok(Original { source: o.source.clone(), function: o.function.clone(), line: o.line, column: o.column })
}

fn normalize_source(source: &str) -> String {
    source.split(['?', '#']).next().unwrap_or("").replace('\\', "/")
        .trim_start_matches("webpack:///").trim_start_matches("./").to_owned()
}

fn fingerprint(exception_type: &str, message: &str, frames: &[Frame]) -> String {
    let mut hash = Sha256::new();
    fn field(hash: &mut Sha256, value: &str) {
        hash.update((value.len() as u64).to_be_bytes()); hash.update(value.as_bytes());
    }
    field(&mut hash, "turmeric-error-v1"); field(&mut hash, exception_type);
    let originals: Vec<_> = frames.iter().filter(|f| f.in_app).filter_map(|f| f.original.as_ref()).take(5).collect();
    if originals.is_empty() {
        static RUN: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"[A-Za-z0-9_-]*[0-9][A-Za-z0-9_-]*").unwrap());
        let template = RUN.replace_all(message, "?").split_whitespace().collect::<Vec<_>>().join(" ");
        field(&mut hash, "message"); field(&mut hash, &template);
    } else {
        field(&mut hash, "stack");
        for o in originals {
            field(&mut hash, &normalize_source(&o.source)); field(&mut hash, o.function.as_deref().unwrap_or(""));
            field(&mut hash, &o.line.to_string()); field(&mut hash, &o.column.to_string());
        }
    }
    use std::fmt::Write as _;
    let mut output = String::with_capacity(67);
    output.push_str("v1:");
    for byte in hash.finalize() { write!(&mut output, "{byte:02x}").expect("string write"); }
    output
}

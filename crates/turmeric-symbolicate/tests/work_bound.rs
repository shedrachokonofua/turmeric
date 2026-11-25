//! Per-batch map work caps. The counting [`Artifacts`] proves that fetches and
//! parses stop at the stated constants however many frames one batch carries.
//! The ignored test measures the worst-case batch at both caps; see spec §8.2.

use std::{cell::Cell, collections::BTreeMap, time::Duration};

use turmeric_protocol::ingested::IngestedStackFrame;
use turmeric_symbolicate::{
    Artifacts, DEFAULT_CACHE_BYTES, ErrorInput, MAX_MAP_BYTES, MAX_MAP_FETCHES_PER_BATCH,
    MAX_MAP_PARSES_PER_BATCH, MAX_MAP_TOKENS, MAX_OWNED_STRING_BYTES,
    MAX_SYMBOLICATED_BYTES_PER_BATCH, Reason, SymbolicationBudget, Symbolicator,
};
use turmeric_telemetry::Metrics;

/// More than the two thousand frames the acceptance calls for; the caps must
/// not move with this number.
const FRAMES: usize = 2_000;

/// Cache age for the expiry tests. Production keeps `CACHE_MAX_AGE` (30 s).
/// The 2,000-frame reload batch must finish inside it so that its later frames
/// hit the freshly parsed entry; the tests then sleep just past it.
const SHORT_CACHE_AGE: Duration = Duration::from_secs(2);

struct CountingStore<'a> {
    maps: BTreeMap<String, &'a [u8]>,
    fetches: Cell<usize>,
    reads: Cell<usize>,
}

impl<'a> CountingStore<'a> {
    fn new(maps: impl IntoIterator<Item = (&'a str, &'a [u8])>) -> Self {
        Self {
            maps: maps
                .into_iter()
                .map(|(key, bytes)| (key.to_owned(), bytes))
                .collect(),
            fetches: Cell::new(0),
            reads: Cell::new(0),
        }
    }
}

impl Artifacts for CountingStore<'_> {
    async fn load_map(&mut self, key: &str, limit: usize) -> Result<(), Reason> {
        assert_eq!(limit, MAX_MAP_BYTES);
        self.fetches.set(self.fetches.get() + 1);
        match self.maps.get(key) {
            Some(_) => Ok(()),
            None => Err(Reason::MissingMap),
        }
    }

    fn map(&self, key: &str, limit: usize) -> Result<&[u8], Reason> {
        assert_eq!(limit, MAX_MAP_BYTES);
        self.reads.set(self.reads.get() + 1);
        self.maps.get(key).copied().ok_or(Reason::MissingMap)
    }
}

fn frame(url: &str) -> IngestedStackFrame {
    IngestedStackFrame {
        url: url.into(),
        function: "minified".into(),
        line: Some(1),
        // `map_with_tokens` starts at zero-based column 1 ("CAAAA").
        column: Some(2),
    }
}

async fn run(
    symbolicator: &mut Symbolicator,
    store: &mut CountingStore<'_>,
    release: &str,
    stack: &[IngestedStackFrame],
    budget: &mut SymbolicationBudget,
) -> turmeric_symbolicate::SymbolicatedError {
    symbolicator
        .symbolicate(
            store,
            ErrorInput {
                project: "p",
                release,
                page: "https://app.test/page",
                exception_type: "TypeError",
                message: "",
                stack,
            },
            budget,
        )
        .await
}

/// A regular v3 map with `count` mappings on generated line 0, one column
/// apart, all at the same original position and name.
fn map_with_tokens(count: usize) -> Vec<u8> {
    let mut mappings = String::with_capacity(count * 6);
    for index in 0..count {
        if index > 0 {
            mappings.push(',');
        }
        mappings.push_str("CAAAA");
    }
    format!(r#"{{"version":3,"sources":["src/app.js"],"names":["fn"],"mappings":"{mappings}"}}"#)
        .into_bytes()
}

/// One valid map whose flattened entry exceeds the 8 MiB cache: one batch of
/// 2,000 identical frames fetches and parses it once and resolves every frame
/// from the batch's retained entry.
#[tokio::test]
async fn one_uncacheable_map_is_fetched_and_parsed_once() {
    let body = map_with_tokens(MAX_MAP_TOKENS);
    let mut store = CountingStore::new([("sourcemaps/p/a/assets/app.js.map", body.as_slice())]);
    let mut symbolicator = Symbolicator::new(DEFAULT_CACHE_BYTES, Metrics::in_memory());
    let mut budget = SymbolicationBudget::new(MAX_SYMBOLICATED_BYTES_PER_BATCH);
    let stack = vec![frame("https://app.test/assets/app.js"); FRAMES];

    let result = run(&mut symbolicator, &mut store, "a", &stack, &mut budget).await;

    assert_eq!(store.fetches.get(), 1);
    assert_eq!(budget.fetches(), 1);
    assert_eq!(store.reads.get(), 1);
    assert_eq!(budget.parses(), 1);
    assert!(
        result
            .frames
            .iter()
            .all(|frame| frame.original.is_some() && frame.reason.is_none()),
        "the retained uncached entry resolves every frame without another parse"
    );
}

/// One invalid 16 MiB-class body: the first frame fetches and parses it, the
/// batch remembers `InvalidMap`, and every later frame reuses that outcome.
#[tokio::test]
async fn invalid_map_is_fetched_and_parsed_once() {
    let body = vec![b' '; MAX_MAP_BYTES];
    let mut store = CountingStore::new([("sourcemaps/p/a/assets/app.js.map", body.as_slice())]);
    let mut symbolicator = Symbolicator::new(DEFAULT_CACHE_BYTES, Metrics::in_memory());
    let mut budget = SymbolicationBudget::new(MAX_SYMBOLICATED_BYTES_PER_BATCH);
    let stack = vec![frame("https://app.test/assets/app.js"); FRAMES];

    let result = run(&mut symbolicator, &mut store, "a", &stack, &mut budget).await;

    assert_eq!(store.fetches.get(), 1);
    assert_eq!(budget.fetches(), 1);
    assert_eq!(store.reads.get(), 1);
    assert_eq!(budget.parses(), 1);
    for (index, frame) in result.frames.iter().enumerate() {
        assert!(frame.original.is_none(), "frame {index}");
        assert_eq!(frame.reason, Some(Reason::InvalidMap), "frame {index}");
        assert_eq!(frame.raw, stack[index]);
    }
}

/// Two alternating uncacheable keys: each switch replaces the retained entry,
/// so the batch spends exactly its fetch and parse caps. Frames that would
/// need more work keep their raw fields with `work_exhausted`; the key left in
/// the retained slot still resolves because it costs no map work.
#[tokio::test]
async fn alternating_uncacheable_keys_stop_at_the_caps() {
    let body = map_with_tokens(MAX_MAP_TOKENS);
    let mut store = CountingStore::new([
        ("sourcemaps/p/a/assets/one.js.map", body.as_slice()),
        ("sourcemaps/p/a/assets/two.js.map", body.as_slice()),
    ]);
    let mut symbolicator = Symbolicator::new(DEFAULT_CACHE_BYTES, Metrics::in_memory());
    let mut budget = SymbolicationBudget::new(MAX_SYMBOLICATED_BYTES_PER_BATCH);
    let stack: Vec<_> = (0..FRAMES)
        .map(|index| {
            frame(if index % 2 == 0 {
                "https://app.test/assets/one.js"
            } else {
                "https://app.test/assets/two.js"
            })
        })
        .collect();

    let result = run(&mut symbolicator, &mut store, "a", &stack, &mut budget).await;

    assert_eq!(store.fetches.get(), MAX_MAP_FETCHES_PER_BATCH);
    assert_eq!(budget.fetches(), MAX_MAP_FETCHES_PER_BATCH);
    assert_eq!(store.reads.get(), MAX_MAP_PARSES_PER_BATCH);
    assert_eq!(budget.parses(), MAX_MAP_PARSES_PER_BATCH);
    for (index, frame) in result.frames.iter().enumerate() {
        // The first eight frames parse one map each; after the cap, only the
        // key in the retained slot (the eighth frame's `two.js`) resolves.
        if index < MAX_MAP_PARSES_PER_BATCH || index % 2 == 1 {
            assert!(frame.original.is_some(), "frame {index}");
            assert!(frame.reason.is_none(), "frame {index}");
        } else {
            assert!(frame.original.is_none(), "frame {index}");
            assert_eq!(frame.reason, Some(Reason::WorkExhausted), "frame {index}");
            assert_eq!(frame.raw, stack[index]);
        }
    }
}

/// A missing map costs one bounded fetch, no parse, and one remembered
/// outcome for every later frame.
#[tokio::test]
async fn missing_map_is_fetched_once() {
    let mut store: CountingStore<'static> = CountingStore::new([]);
    let mut symbolicator = Symbolicator::new(DEFAULT_CACHE_BYTES, Metrics::in_memory());
    let mut budget = SymbolicationBudget::new(MAX_SYMBOLICATED_BYTES_PER_BATCH);
    let stack = vec![frame("https://app.test/assets/app.js"); FRAMES];

    let result = run(&mut symbolicator, &mut store, "a", &stack, &mut budget).await;

    assert_eq!(store.fetches.get(), 1);
    assert_eq!(budget.fetches(), 1);
    assert_eq!(store.reads.get(), 0);
    assert_eq!(budget.parses(), 0);
    for (index, frame) in result.frames.iter().enumerate() {
        assert!(frame.original.is_none(), "frame {index}");
        assert_eq!(frame.reason, Some(Reason::MissingMap), "frame {index}");
        assert_eq!(frame.raw, stack[index]);
    }
}

/// A cap-spent frame that names an expired cached map must not remove that
/// entry from the process-wide cache. The next batch still finds it and
/// reloads it, so one tenant's capped batch cannot force another tenant's
/// map to be fetched and parsed again.
#[tokio::test]
async fn spent_batch_keeps_expired_cache_entries() {
    let small = map_with_tokens(1);
    let large = map_with_tokens(MAX_MAP_TOKENS);
    let mut store = CountingStore::new([
        ("sourcemaps/p/a/assets/app.js.map", small.as_slice()),
        ("sourcemaps/p/a/assets/one.js.map", large.as_slice()),
        ("sourcemaps/p/a/assets/two.js.map", large.as_slice()),
    ]);
    let mut symbolicator = Symbolicator::new(DEFAULT_CACHE_BYTES, Metrics::in_memory())
        .with_cache_max_age(SHORT_CACHE_AGE);
    let mut first = SymbolicationBudget::new(MAX_SYMBOLICATED_BYTES_PER_BATCH);
    let cached = frame("https://app.test/assets/app.js");
    run(
        &mut symbolicator,
        &mut store,
        "a",
        std::slice::from_ref(&cached),
        &mut first,
    )
    .await;
    assert_eq!(store.fetches.get(), 1);
    let retained = symbolicator.cache_bytes();
    assert!(retained > 0);

    tokio::time::sleep(SHORT_CACHE_AGE + Duration::from_millis(50)).await;

    let mut second = SymbolicationBudget::new(MAX_SYMBOLICATED_BYTES_PER_BATCH);
    let mut stack: Vec<_> = (0..MAX_MAP_FETCHES_PER_BATCH)
        .map(|index| {
            frame(&format!(
                "https://app.test/assets/{}.js",
                if index % 2 == 0 { "one" } else { "two" }
            ))
        })
        .collect();
    stack.push(cached);
    let result = run(&mut symbolicator, &mut store, "a", &stack, &mut second).await;

    assert_eq!(second.fetches(), MAX_MAP_FETCHES_PER_BATCH);
    assert_eq!(
        result.frames.last().unwrap().reason,
        Some(Reason::WorkExhausted)
    );
    assert_eq!(
        symbolicator.cache_bytes(),
        retained,
        "the expired entry stays cached when the cap refuses its reload"
    );
}

/// A successful reload replaces the expired entry; it must not stay in the LRU
/// beside the new parse. A 2,000-frame batch of one cacheable key after expiry
/// costs one fetch and one parse, and the cache holds one entry.
#[tokio::test]
async fn expired_entry_is_reloaded_once_per_batch() {
    let body = map_with_tokens(1);
    let mut store = CountingStore::new([("sourcemaps/p/a/assets/app.js.map", body.as_slice())]);
    let mut symbolicator = Symbolicator::new(DEFAULT_CACHE_BYTES, Metrics::in_memory())
        .with_cache_max_age(SHORT_CACHE_AGE);
    let stack = vec![frame("https://app.test/assets/app.js"); FRAMES];
    let mut warm = SymbolicationBudget::new(MAX_SYMBOLICATED_BYTES_PER_BATCH);
    run(&mut symbolicator, &mut store, "a", &stack, &mut warm).await;
    assert_eq!(warm.fetches(), 1);
    let one = symbolicator.cache_bytes();
    assert!(one > 0);

    tokio::time::sleep(SHORT_CACHE_AGE + Duration::from_millis(50)).await;

    let mut budget = SymbolicationBudget::new(MAX_SYMBOLICATED_BYTES_PER_BATCH);
    let result = run(&mut symbolicator, &mut store, "a", &stack, &mut budget).await;
    assert_eq!(budget.fetches(), 1);
    assert_eq!(budget.parses(), 1);
    assert!(result.frames.iter().all(|frame| frame.original.is_some()));
    assert_eq!(
        symbolicator.cache_bytes(),
        one,
        "the reload replaces the expired entry instead of duplicating it"
    );
}

fn repeat_join(item: &str, count: usize, separator: &str) -> String {
    let mut out = String::with_capacity(count * (item.len() + separator.len()));
    for index in 0..count {
        if index > 0 {
            out.push_str(separator);
        }
        out.push_str(item);
    }
    out
}

/// The measured worst shape from spec §8.2: 475,000 tokens, 149,900 names,
/// one source and a `sourceRoot` that fills the owned-string budget, padded
/// with JSON whitespace to exactly 16 MiB.
fn worst_map() -> Vec<u8> {
    let head = format!("AAAAA;{}", repeat_join("AAAAC", 149_899, ";"));
    let mappings = format!("{head};{}", repeat_join("A", MAX_MAP_TOKENS - 149_900, ";"));
    let names = repeat_join(r#""a""#, 149_900, ",");
    let source = "a.js";
    let sources = format!(r#""{source}""#);
    let root = MAX_OWNED_STRING_BYTES - 149_900 - source.len() - mappings.len();
    let body = format!(
        r#"{{"version":3,"sourceRoot":"{}","sources":[{sources}],"names":[{names}],"mappings":"{mappings}"}}"#,
        "r".repeat(root)
    );
    assert!(
        body.len() <= MAX_MAP_BYTES,
        "the worst body fits the raw cap"
    );
    let mut body = body.into_bytes();
    body.resize(MAX_MAP_BYTES, b' ');
    body
}

/// Release-mode worst-case batch at both caps: eight distinct keys, each the
/// 16 MiB worst body, then 2,000 frames. Frames name a generated line the map
/// does not cover, so this times the capped fetch/parse work and frame loop
/// without the separate 512 KiB output budget stopping it after one frame.
/// Object-storage transfer is bounded by the same eight fetches of at most
/// 16 MiB each.
///
/// Reproduction: `cargo test --release -p turmeric-symbolicate --test
/// work_bound -- --ignored --nocapture`.
#[tokio::test]
#[ignore = "release-mode worst-case measurement; see spec §8.2"]
async fn worst_case_batch_at_the_caps() {
    let body = worst_map();
    let keys: Vec<String> = (0..MAX_MAP_PARSES_PER_BATCH)
        .map(|index| format!("sourcemaps/p/a/assets/k{index}.js.map"))
        .collect();
    let mut store = CountingStore::new(keys.iter().map(|key| (key.as_str(), body.as_slice())));
    let mut symbolicator = Symbolicator::new(DEFAULT_CACHE_BYTES, Metrics::in_memory());
    let mut budget = SymbolicationBudget::new(MAX_SYMBOLICATED_BYTES_PER_BATCH);
    let stack: Vec<_> = (0..FRAMES)
        .map(|index| IngestedStackFrame {
            url: format!(
                "https://app.test/assets/k{}.js",
                index % MAX_MAP_PARSES_PER_BATCH
            ),
            function: "minified".into(),
            // `worst_map` covers generated lines 0..MAX_MAP_TOKENS only.
            line: Some(MAX_MAP_TOKENS as u32 + 1),
            column: Some(1),
        })
        .collect();

    let started = std::time::Instant::now();
    let result = run(&mut symbolicator, &mut store, "a", &stack, &mut budget).await;
    let elapsed = started.elapsed();

    assert_eq!(budget.fetches(), MAX_MAP_FETCHES_PER_BATCH);
    assert_eq!(budget.parses(), MAX_MAP_PARSES_PER_BATCH);
    assert_eq!(result.frames.len(), FRAMES);

    println!(
        "worst-case batch at the caps: {elapsed:?}; fetches {}, parses {}",
        budget.fetches(),
        budget.parses()
    );
    assert!(
        elapsed < Duration::from_secs(30),
        "the batch must stay well inside the worker's 30 s ACK_WAIT, measured {elapsed:?}"
    );
}

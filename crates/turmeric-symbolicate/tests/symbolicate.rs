use std::{cell::Cell, collections::BTreeMap};
use turmeric_protocol::ingested::IngestedStackFrame;
use turmeric_symbolicate::{
    Artifacts, ErrorInput, MAX_MAP_BYTES, MAX_OWNED_STRING_BYTES, MAX_SYMBOLICATED_BYTES_PER_BATCH,
    Reason, SymbolicationBudget, Symbolicator,
};
use turmeric_telemetry::Metrics;

const A: &[u8] = include_bytes!("fixtures/a/app.js.map");
const B: &[u8] = include_bytes!("fixtures/b/app.js.map");
const JS_A: &str = include_str!("fixtures/a/app.js");
const JS_B: &str = include_str!("fixtures/b/app.js");

#[derive(Default)]
struct Store<'a> {
    maps: BTreeMap<String, &'a [u8]>,
    directive: Option<&'a str>,
    reads: Cell<usize>,
    unavailable: bool,
}
impl Artifacts for Store<'_> {
    fn map(&self, key: &str, limit: usize) -> Result<&[u8], Reason> {
        assert_eq!(limit, MAX_MAP_BYTES);
        self.reads.set(self.reads.get() + 1);
        if self.unavailable {
            return Err(Reason::Unavailable);
        }
        self.maps.get(key).copied().ok_or(Reason::MissingMap)
    }
    fn source_mapping_url(&self, _: &str, _: &str, _: &str) -> Option<&str> {
        self.directive
    }
}
fn store() -> Store<'static> {
    Store {
        maps: [
            ("sourcemaps/p/a/assets/app.js.map".into(), A),
            ("sourcemaps/p/b/assets/app.js.map".into(), B),
        ]
        .into(),
        ..Store::default()
    }
}
fn frame(js: &str, needle: &str) -> IngestedStackFrame {
    IngestedStackFrame {
        url: "https://app.test/assets/app.js?v=3#x".into(),
        function: "minified".into(),
        line: Some(1),
        column: Some((js.find(needle).unwrap() + 1) as u32),
    }
}
async fn run(
    s: &mut Symbolicator,
    store: &mut Store<'_>,
    release: &str,
    message: &str,
    stack: &[IngestedStackFrame],
) -> turmeric_symbolicate::SymbolicatedError {
    let mut budget = SymbolicationBudget::new(usize::MAX);
    run_with_budget(s, store, release, message, stack, &mut budget).await
}
async fn run_with_budget(
    s: &mut Symbolicator,
    store: &mut Store<'_>,
    release: &str,
    message: &str,
    stack: &[IngestedStackFrame],
    budget: &mut SymbolicationBudget,
) -> turmeric_symbolicate::SymbolicatedError {
    s.symbolicate(
        store,
        ErrorInput {
            project: "p",
            release,
            page: "https://app.test/page",
            exception_type: "TypeError",
            message,
            stack,
        },
        budget,
    )
    .await
}

#[tokio::test]
async fn original_coordinates_release_stability_and_distinct_sites() {
    let metrics = Metrics::in_memory();
    let mut s = Symbolicator::new(8192, metrics.clone());
    let mut store = store();
    let first = run(
        &mut s,
        &mut store,
        "a",
        "user 123",
        &[frame(JS_A, "checkout")],
    )
    .await;
    let o = first.frames[0].original.as_ref().unwrap();
    assert_eq!(
        (&*o.source, o.function.as_deref(), o.line, o.column),
        ("app.js", Some("checkout"), 1, 17)
    );
    let second = run(
        &mut s,
        &mut store,
        "b",
        "different",
        &[frame(JS_B, "checkout")],
    )
    .await;
    assert_eq!(first.fingerprint, second.fingerprint);
    let other = run(
        &mut s,
        &mut store,
        "a",
        "user 123",
        &[frame(JS_A, "receipt")],
    )
    .await;
    assert_ne!(first.fingerprint, other.fingerprint);
    let mut external = frame(JS_A, "receipt");
    external.url = "https://vendor.test/assets/app.js".into();
    let with_vendor = run(
        &mut s,
        &mut store,
        "a",
        "ignored",
        &[frame(JS_A, "checkout"), external],
    )
    .await;
    assert!(!with_vendor.frames[1].in_app);
    assert_eq!(first.fingerprint, with_vendor.fingerprint);
    let snapshot = metrics.snapshot();
    assert_eq!(
        snapshot.counter("turmeric.symbolicate.cache", &[("result", "miss")]),
        2
    );
    assert_eq!(
        snapshot.counter("turmeric.symbolicate.cache", &[("result", "hit")]),
        3
    );
}

#[tokio::test]
async fn failures_preserve_raw_and_template_fallback() {
    let mut s = Symbolicator::new(1024, Metrics::in_memory());
    let mut store = Store::default();
    let raw = frame(JS_A, "checkout");
    let missing = run(
        &mut s,
        &mut store,
        "a",
        "order 123 id a12b",
        std::slice::from_ref(&raw),
    )
    .await;
    assert_eq!(missing.frames[0].raw, raw);
    assert_eq!(missing.frames[0].reason, Some(Reason::MissingMap));
    assert_eq!(
        missing.fingerprint,
        run(&mut s, &mut store, "b", "order 456 id f99e", &[])
            .await
            .fingerprint
    );
    assert_ne!(
        missing.fingerprint,
        run(&mut s, &mut store, "b", "payment failed", &[])
            .await
            .fingerprint
    );
    store
        .maps
        .insert("sourcemaps/p/a/assets/app.js.map".into(), b"not json");
    assert_eq!(
        run(&mut s, &mut store, "a", "", std::slice::from_ref(&raw))
            .await
            .frames[0]
            .reason,
        Some(Reason::InvalidMap)
    );
    store.unavailable = true;
    assert_eq!(
        run(&mut s, &mut store, "a", "", std::slice::from_ref(&raw))
            .await
            .frames[0]
            .reason,
        Some(Reason::Unavailable)
    );
    assert_eq!(
        run(&mut s, &mut store, "", "", std::slice::from_ref(&raw))
            .await
            .frames[0]
            .reason,
        Some(Reason::MissingRelease)
    );
    let mut zero = raw.clone();
    zero.column = Some(0);
    assert_eq!(
        run(&mut s, &mut store, "a", "", &[zero]).await.frames[0].reason,
        Some(Reason::InvalidCoordinates)
    );
    store.unavailable = false;
    let oversized = vec![b' '; MAX_MAP_BYTES + 1];
    store
        .maps
        .insert("sourcemaps/p/a/assets/app.js.map".into(), &oversized);
    assert_eq!(
        run(&mut s, &mut store, "a", "", &[raw]).await.frames[0].reason,
        Some(Reason::OversizedMap)
    );
}

#[tokio::test]
async fn stored_directive_is_local_key_only_and_scoped() {
    let mut s = Symbolicator::new(8192, Metrics::in_memory());
    let mut store = Store {
        directive: Some("https://untrusted.test/private/custom.map?x=1"),
        ..Store::default()
    };
    store
        .maps
        .insert("sourcemaps/p/a/private/custom.map".into(), A);
    assert!(
        run(&mut s, &mut store, "a", "", &[frame(JS_A, "checkout")])
            .await
            .frames[0]
            .original
            .is_some()
    );
    assert_eq!(
        run(&mut s, &mut store, "b", "", &[frame(JS_A, "checkout")])
            .await
            .frames[0]
            .reason,
        Some(Reason::MissingMap)
    );
    store.directive = Some("data:application/json,{}");
    assert_eq!(
        run(&mut s, &mut store, "a", "", &[frame(JS_A, "checkout")])
            .await
            .frames[0]
            .reason,
        Some(Reason::InvalidUrl)
    );
}

#[tokio::test]
async fn cache_bytes_eviction_and_oversized_bypass() {
    let mut store = store();
    let mut s = Symbolicator::new(usize::MAX, Metrics::in_memory());
    let f = frame(JS_A, "checkout");
    run(&mut s, &mut store, "a", "", std::slice::from_ref(&f)).await;
    let one = s.cache_bytes();
    assert!(one > A.len());
    let mut s = Symbolicator::new(one, Metrics::in_memory());
    for release in ["a", "b", "a"] {
        let result = run(&mut s, &mut store, release, "", std::slice::from_ref(&f)).await;
        assert!(result.frames[0].original.is_some());
        assert!(s.cache_bytes() <= one);
    }
    assert_eq!(store.reads.get(), 4);
    let mut s = Symbolicator::new(one - 1, Metrics::in_memory());
    for _ in 0..2 {
        assert!(
            run(&mut s, &mut store, "a", "", std::slice::from_ref(&f))
                .await
                .frames[0]
                .original
                .is_some()
        );
    }
    assert_eq!(s.cache_bytes(), 0);
    assert_eq!(store.reads.get(), 6);
    s.clear();
    assert_eq!(s.cache_bytes(), 0);
}

#[tokio::test]
async fn batch_budget_bounds_resolved_output_for_a_near_cap_source() {
    let source = "a".repeat(MAX_OWNED_STRING_BYTES - 1024);
    let body = format!(r#"{{"version":3,"sources":["{source}"],"names":[],"mappings":"AAAA"}}"#);
    let mut store = Store::default();
    store
        .maps
        .insert("sourcemaps/p/a/assets/app.js.map".into(), body.as_bytes());
    store
        .maps
        .insert("sourcemaps/p/b/assets/app.js.map".into(), B);
    let mut s = Symbolicator::new(8 * 1024 * 1024, Metrics::in_memory());
    let mut budget = SymbolicationBudget::new(MAX_SYMBOLICATED_BYTES_PER_BATCH);
    let raw = IngestedStackFrame {
        url: "https://app.test/assets/app.js".into(),
        function: "minified".into(),
        line: Some(1),
        column: Some(1),
    };
    let stack = vec![raw.clone(); 4096];
    let result = run_with_budget(&mut s, &mut store, "a", "", &stack, &mut budget).await;
    let retained: usize = result
        .frames
        .iter()
        .filter_map(|frame| frame.original.as_ref())
        .map(|original| original.source.len() + original.function.as_ref().map_or(0, String::len))
        .sum();
    assert!(
        retained <= MAX_SYMBOLICATED_BYTES_PER_BATCH,
        "retained {retained} bytes must not exceed the batch budget"
    );
    assert_eq!(
        retained, 0,
        "a near-cap source does not fit the batch budget"
    );
    assert_eq!(budget.remaining(), 0);
    assert!(result.frames.iter().all(|frame| {
        frame.raw == raw
            && frame.original.is_none()
            && frame.reason == Some(Reason::BudgetExhausted)
    }));
    assert_eq!(
        store.reads.get(),
        1,
        "the spent budget stops further map reads"
    );

    // A normal stack still resolves exactly as before under the same budget.
    let mut budget = SymbolicationBudget::new(MAX_SYMBOLICATED_BYTES_PER_BATCH);
    let normal = run_with_budget(
        &mut s,
        &mut store,
        "b",
        "",
        &[frame(JS_B, "checkout")],
        &mut budget,
    )
    .await;
    let original = normal.frames[0].original.as_ref().unwrap();
    assert_eq!(
        (
            &*original.source,
            original.function.as_deref(),
            original.line,
            original.column
        ),
        ("app.js", Some("checkout"), 1, 17)
    );
    assert!(budget.remaining() < MAX_SYMBOLICATED_BYTES_PER_BATCH);

    // A source that fits charges raw plus escaped bytes, then the next frame
    // spends the rest; retained output is still at most the cap.
    let fit_source = "a".repeat(MAX_SYMBOLICATED_BYTES_PER_BATCH / 2 - 64);
    let fit_body =
        format!(r#"{{"version":3,"sources":["{fit_source}"],"names":[],"mappings":"AAAA"}}"#);
    let mut fit_store = Store::default();
    fit_store.maps.insert(
        "sourcemaps/p/c/assets/app.js.map".into(),
        fit_body.as_bytes(),
    );
    let mut s = Symbolicator::new(8 * 1024 * 1024, Metrics::in_memory());
    let mut budget = SymbolicationBudget::new(MAX_SYMBOLICATED_BYTES_PER_BATCH);
    let fitted = run_with_budget(&mut s, &mut fit_store, "c", "", &stack, &mut budget).await;
    let retained: usize = fitted
        .frames
        .iter()
        .filter_map(|frame| frame.original.as_ref())
        .map(|original| original.source.len() + original.function.as_ref().map_or(0, String::len))
        .sum();
    assert_eq!(retained, fit_source.len());
    assert!(retained <= MAX_SYMBOLICATED_BYTES_PER_BATCH);
    assert_eq!(budget.remaining(), 0, "the second frame spent the rest");
    assert_eq!(
        fitted.frames[0].original.as_ref().unwrap().source.len(),
        fit_source.len()
    );
    assert!(fitted.frames[1..].iter().all(|frame| {
        frame.original.is_none() && frame.reason == Some(Reason::BudgetExhausted)
    }));
    assert_eq!(fit_store.reads.get(), 1);
}

/// One errors batch may name a distinct frame URL per frame. A sourcemap miss
/// used to cost one object-storage read per frame, on the shared worker path;
/// loads must be charged to the per-batch budget.
#[tokio::test]
async fn distinct_missing_maps_are_fetched_within_a_batch_budget() {
    use turmeric_symbolicate::MAX_MAP_READS_PER_BATCH;

    let mut store = Store::default();
    let stack: Vec<IngestedStackFrame> = (0..500)
        .map(|index| IngestedStackFrame {
            url: format!("https://app.test/assets/missing-{index}.js"),
            function: "minified".into(),
            line: Some(1),
            column: Some(1),
        })
        .collect();
    let mut s = Symbolicator::new(8 * 1024 * 1024, Metrics::in_memory());
    let mut budget = SymbolicationBudget::new(MAX_SYMBOLICATED_BYTES_PER_BATCH);
    let error = run_with_budget(&mut s, &mut store, "r", "", &stack, &mut budget).await;
    assert!(error.frames.iter().all(|frame| frame.original.is_none()));
    assert!(
        store.reads.get() <= MAX_MAP_READS_PER_BATCH,
        "{} storage reads for {} frames",
        store.reads.get(),
        stack.len()
    );
    assert!(budget.spent(), "spent reads stop the rest of the batch");
}

//! Throwaway peak-allocation probe for item 177. Not part of the change.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use turmeric_protocol::ingested::IngestedStackFrame;
use turmeric_symbolicate::{
    Artifacts, DEFAULT_CACHE_BYTES, ErrorInput, MAX_MAP_BYTES, Reason, Symbolicator,
};
use turmeric_telemetry::Metrics;

struct Counting;
static CURRENT: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn chunk(size: usize) -> usize {
    if size >= 128 * 1024 {
        (size + 4095) & !4095
    } else {
        ((size + 8 + 15) & !15).max(32)
    }
}

fn grow(bytes: usize) {
    let now = CURRENT.fetch_add(bytes, Relaxed) + bytes;
    PEAK.fetch_max(now, Relaxed);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            grow(chunk(layout.size()));
        }
        pointer
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            grow(chunk(layout.size()));
        }
        pointer
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) };
        CURRENT.fetch_sub(chunk(layout.size()), Relaxed);
    }
    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let moved = unsafe { System.realloc(pointer, layout, new_size) };
        if !moved.is_null() {
            let old = chunk(layout.size());
            let new = chunk(new_size);
            if new >= old {
                grow(new - old);
            } else {
                CURRENT.fetch_sub(old - new, Relaxed);
            }
        }
        moved
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

struct Store {
    bytes: Vec<u8>,
}

impl Artifacts for Store {
    fn map(&self, _key: &str, limit: usize) -> Result<&[u8], Reason> {
        assert_eq!(limit, MAX_MAP_BYTES);
        Ok(&self.bytes)
    }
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

/// `n` tokens, one per generated line (`A;A;...`): the worst layout for lines.
fn tokens_lines(n: usize) -> String {
    repeat_join("A", n, ";")
}

/// `referenced` tokens whose first id is 0 and each later one bumps the id by one
/// (`first` is the zero-delta token, `step` the bump), then `n - referenced`
/// plain tokens. The ids run 0..referenced, so every entry is referenced once.
fn referencing(first: &str, step: &str, referenced: usize, n: usize) -> String {
    let head = format!("{first};{}", repeat_join(step, referenced - 1, ";"));
    if n > referenced {
        format!("{head};{}", repeat_join("A", n - referenced, ";"))
    } else {
        head
    }
}

const W: usize = 4 * 1024 * 1024;

/// Pads with trailing spaces (JSON whitespace, no allocation) to exactly the raw cap.
fn pad(mut text: String) -> String {
    assert!(text.len() <= MAX_MAP_BYTES, "body {} over the cap", text.len());
    let missing = MAX_MAP_BYTES - text.len();
    text.extend(std::iter::repeat_n(' ', missing));
    text
}

fn body(shape: &str, n: usize) -> String {
    let m = tokens_lines(n);
    let ml = m.len();
    let text = match shape {
        "content_fill" => {
            let c = (W - ml - 64) / 2;
            format!(
                r#"{{"version":3,"sources":["a.js"],"sourcesContent":["{}"],"names":[],"mappings":"{m}"}}"#,
                "c".repeat(c)
            )
        }
        "root_fill" => {
            let r = (W - ml - 64) / 5;
            format!(
                r#"{{"version":3,"sourceRoot":"{}","sources":["a.js"],"names":[],"mappings":"{m}"}}"#,
                "r".repeat(r)
            )
        }
        "sources_fill" => {
            let s = (W - ml - 64) / 4;
            format!(
                r#"{{"version":3,"sources":["{}"],"names":[],"mappings":"{m}"}}"#,
                "s".repeat(s)
            )
        }
        "sources_short_plus_content" => {
            let short = repeat_join(r#""a""#, 149_900, ",");
            let c = (W - ml - 4 * 149_900 - 64) / 2;
            format!(
                r#"{{"version":3,"sources":[{short}],"sourcesContent":["{}"],"names":[],"mappings":"{m}"}}"#,
                "c".repeat(c)
            )
        }
        "names_numbers_plus_content" => {
            let numbers = repeat_join("0", 149_900, ",");
            let c = (W - ml - 64) / 2;
            format!(
                r#"{{"version":3,"sources":["a.js"],"sourcesContent":["{}"],"names":[{numbers}],"mappings":"{m}"}}"#,
                "c".repeat(c)
            )
        }
        "names_short_plus_content" => {
            let short = repeat_join(r#""a""#, 149_900, ",");
            let c = (W - ml - 2 * 149_900 - 64) / 2;
            format!(
                r#"{{"version":3,"sources":["a.js"],"sourcesContent":["{}"],"names":[{short}],"mappings":"{m}"}}"#,
                "c".repeat(c)
            )
        }
        "objects_plus_content" => {
            let objects = repeat_join(r#"{"a":0}"#, 74_900, ",");
            let c = (W - ml - 64) / 2;
            format!(
                r#"{{"version":3,"x":[{objects}],"sources":["a.js"],"sourcesContent":["{}"],"names":[],"mappings":"{m}"}}"#,
                "c".repeat(c)
            )
        }
        "sourcesContent_short_plus_sources" => {
            let short = repeat_join(r#""a""#, 149_900, ",");
            let s = (W - ml - 2 * 149_900 - 64) / 4;
            format!(
                r#"{{"version":3,"sources":["{}"],"sourcesContent":[{short}],"names":[],"mappings":"{m}"}}"#,
                "s".repeat(s)
            )
        }
        "content_nulls_plus_sources_fill" => {
            let nulls = repeat_join("null", 149_900, ",");
            let s = (W - ml - 64) / 4;
            format!(
                r#"{{"version":3,"sources":["{}"],"sourcesContent":[{nulls}],"names":[],"mappings":"{m}"}}"#,
                "s".repeat(s)
            )
        }
        // Every source is referenced by its own token, so the parser interns all.
        "sources_referenced_all" => {
            let mappings = referencing("AAAA", "ACAA", 149_900, n);
            let short = repeat_join(r#""a""#, 149_900, ",");
            let c = (W - mappings.len() - 4 * 149_900 - 64) / 2;
            format!(
                r#"{{"version":3,"sources":[{short}],"sourcesContent":["{}"],"names":[],"mappings":"{mappings}"}}"#,
                "c".repeat(c)
            )
        }
        // Every name is referenced by its own token.
        "names_referenced_all" => {
            let mappings = referencing("AAAAA", "AAAAC", 149_900, n);
            let short = repeat_join(r#""a""#, 149_900, ",");
            let c = (W - mappings.len() - 2 * 149_900 - 64) / 2;
            format!(
                r#"{{"version":3,"sources":["a.js"],"sourcesContent":["{}"],"names":[{short}],"mappings":"{mappings}"}}"#,
                "c".repeat(c)
            )
        }
        // `file` as an array of 149,900 numbers: sourcemap keeps the `Value`
        // alive through the token build, like `names`.
        "file_numbers_plus_content" => {
            let numbers = repeat_join("0", 149_900, ",");
            let c = (W - ml - 64) / 2;
            format!(
                r#"{{"version":3,"file":[{numbers}],"sources":["a.js"],"sourcesContent":["{}"],"names":[],"mappings":"{m}"}}"#,
                "c".repeat(c)
            )
        }
        // `x_metro_module_paths` holds 149,900 owned strings for the whole parse.
        "metro_paths_short_plus_content" => {
            let short = repeat_join(r#""a""#, 149_900, ",");
            let c = (W - ml - 149_900 - 64) / 2;
            format!(
                r#"{{"version":3,"sources":["a.js"],"x_metro_module_paths":[{short}],"sourcesContent":["{}"],"names":[],"mappings":"{m}"}}"#,
                "c".repeat(c)
            )
        }
        "root_two_sources" => {
            let r = 1024 * 1024 - 64;
            format!(
                r#"{{"version":3,"sourceRoot":"{}","sources":["a.js","b.js"],"names":[],"mappings":"AAAA"}}"#,
                "r".repeat(r)
            )
        }
        "names_referenced_string" => {
            let s = 4 * 1024 * 1024 - 64;
            format!(
                r#"{{"version":3,"sources":["a.js"],"names":["{}"],"mappings":"AAAAA"}}"#,
                "n".repeat(s)
            )
        }
        other => panic!("unknown shape {other}"),
    };
    pad(text)
}

async fn measure(shape: &str, n: usize) {
    let text = body(shape, n);
    let len = text.len();
    let mut store = Store {
        bytes: text.into_bytes(),
    };
    let stack = [IngestedStackFrame {
        url: "https://app.test/assets/app.js".into(),
        function: "f".into(),
        line: Some(1),
        column: Some(1),
    }];
    let mut symbolicator = Symbolicator::new(DEFAULT_CACHE_BYTES, Metrics::in_memory());
    let base = CURRENT.load(Relaxed);
    PEAK.store(base, Relaxed);
    let result = symbolicator
        .symbolicate(
            &mut store,
            ErrorInput {
                project: "p",
                release: "r",
                page: "https://app.test/page",
                exception_type: "TypeError",
                message: "",
                stack: &stack,
            },
        )
        .await;
    let peak = PEAK.load(Relaxed).saturating_sub(base);
    let frame = &result.frames[0];
    let mib = |bytes: usize| bytes as f64 / 1048576.0;
    let total = 25.15 + 8.0 + mib(len) + mib(peak);
    println!(
        "probe shape={shape} n={n} body_mib={:.2} peak_mib={:.2} total_mib={:.2} reason={:?} mapped={}",
        mib(len),
        mib(peak),
        total,
        frame.reason,
        frame.original.is_some(),
    );
}

#[tokio::test]
async fn joint_peak() {
    for shape in ["names_referenced_string", "root_two_sources"] {
        measure(shape, 1).await;
    }
    for n in [510_000, 500_000] {
        for shape in ["file_numbers_plus_content", "metro_paths_short_plus_content"] {
            measure(shape, n).await;
        }
    }
}

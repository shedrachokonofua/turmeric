//! Throwaway peak-allocation probe for item 177. Not part of the change.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use turmeric_protocol::ingested::IngestedStackFrame;
use turmeric_symbolicate::{
    Artifacts, DEFAULT_CACHE_BYTES, ErrorInput, MAX_MAP_BYTES, MAX_MAP_TOKENS,
    MAX_OWNED_STRING_BYTES, Reason, Symbolicator,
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

/// Pads with trailing spaces (JSON whitespace, no allocation) to exactly the raw cap.
fn pad(mut text: String) -> String {
    assert!(text.len() <= MAX_MAP_BYTES, "body {} over the cap", text.len());
    let missing = MAX_MAP_BYTES - text.len();
    text.extend(std::iter::repeat_n(' ', missing));
    text
}

/// `n` tokens: the first 149,900 each reference one name by its own id, the rest
/// are plain.
fn referencing_names(n: usize) -> String {
    let head = format!("AAAAA;{}", repeat_join("AAAAC", 149_899, ";"));
    format!("{head};{}", repeat_join("A", n - 149_900, ";"))
}

/// 149,900 names referenced by tokens, one source, and a `file` string of `file_len`
/// bytes. `file` is outside the element budget and was not owned before this change.
fn names_referenced_file(n: usize, file_len: usize) -> String {
    let mappings = referencing_names(n);
    let short = repeat_join(r#""a""#, 149_900, ",");
    format!(
        r#"{{"version":3,"file":"{}","sources":["a.js"],"names":[{short}],"mappings":"{mappings}"}}"#,
        "f".repeat(file_len)
    )
}

async fn measure(label: &str, n: usize, text: String) {
    let len = text.len();
    let mut store = Store {
        bytes: pad(text).into_bytes(),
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
    let total = 25.15 + 8.0 + mib(MAX_MAP_BYTES) + mib(peak);
    println!(
        "probe shape={label} n={n} text_mib={:.2} peak_mib={:.2} total_mib={:.2} reason={:?} mapped={}",
        mib(len),
        mib(peak),
        total,
        frame.reason,
        frame.original.is_some(),
    );
}

#[tokio::test]
async fn joint_peak() {
    let n = MAX_MAP_TOKENS;
    let mappings_len = referencing_names(n).len();
    let names_len = repeat_join(r#""a""#, 149_900, ",").len();
    // Owned bytes: the file, 149,900 one-byte names, the one-byte-root-free source
    // "a.js" (4 bytes) and the mappings text. This is the budget's exact fit.
    let fits = MAX_OWNED_STRING_BYTES - 64 - 149_900 - 4 - mappings_len;
    measure(
        "names_referenced_file_fits",
        n,
        names_referenced_file(n, fits),
    )
    .await;
    // A 14 MB file: the owned budget is exceeded, so the body is rejected untouched.
    let big = MAX_MAP_BYTES - mappings_len - names_len - 512;
    measure("names_referenced_file_big", n, names_referenced_file(n, big)).await;
}

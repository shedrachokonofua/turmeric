//! Throwaway peak-allocation probe for item 177. Not part of the change.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use turmeric_protocol::ingested::IngestedStackFrame;
use turmeric_symbolicate::{
    Artifacts, DEFAULT_CACHE_BYTES, ErrorInput, MAX_MAP_BYTES, MAX_OWNED_STRING_BYTES, Reason,
    Symbolicator,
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

/// `n` tokens, one per generated line (`A;A;...`).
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

/// Pads with trailing spaces (JSON whitespace, no allocation) to exactly the raw cap.
fn pad(mut text: String) -> String {
    assert!(text.len() <= MAX_MAP_BYTES, "body {} over the cap", text.len());
    let missing = MAX_MAP_BYTES - text.len();
    text.extend(std::iter::repeat_n(' ', missing));
    text
}

/// Owned-string bytes left for one body after `used` bytes, with a 64-byte margin.
fn room(used: usize) -> usize {
    MAX_OWNED_STRING_BYTES - used - 64
}

/// Bytes a single non-owned string can take: whatever the raw cap leaves after the
/// mappings text and a fixed allowance for the rest of the body.
fn raw_room(mappings_len: usize) -> usize {
    MAX_MAP_BYTES - mappings_len - 512
}

/// `file` is copied by sourcemap (`file: Option<Value>`) and is not in the owned budget.
fn file_fill(n: usize) -> String {
    let m = tokens_lines(n);
    let f = raw_room(m.len());
    format!(
        r#"{{"version":3,"file":"{}","sources":["a.js"],"names":[],"mappings":"{m}"}}"#,
        "f".repeat(f)
    )
}

/// A top-level unknown member: serde's flatten buffers unknown top-level members.
fn unknown_string(n: usize) -> String {
    let m = tokens_lines(n);
    let u = raw_room(m.len());
    format!(
        r#"{{"version":3,"zz":"{}","sources":["a.js"],"names":[],"mappings":"{m}"}}"#,
        "u".repeat(u)
    )
}

/// 149,990 top-level unknown members, each a key and a zero: the element budget is
/// spent entirely on flattened keys.
fn unknown_keys(n: usize) -> String {
    let m = tokens_lines(n);
    let keys = repeat_join_indexed(149_990);
    format!(r#"{{"version":3,{keys}"sources":["a.js"],"names":[],"mappings":"{m}"}}"#)
}

fn repeat_join_indexed(count: usize) -> String {
    let mut out = String::with_capacity(count * 12);
    for index in 0..count {
        out.push_str(&format!(r#""k{index}":0,"#));
    }
    out
}

/// The worst shape found in the owned budget so far: every name referenced by its
/// own token, and a sourceRoot filling the rest of the owned budget.
fn names_referenced_root(n: usize) -> String {
    let mappings = referencing("AAAAA", "AAAAC", 149_900, n);
    let short = repeat_join(r#""a""#, 149_900, ",");
    let r = room(149_900 + 4 + mappings.len());
    format!(
        r#"{{"version":3,"sourceRoot":"{}","sources":["a.js"],"names":[{short}],"mappings":"{mappings}"}}"#,
        "r".repeat(r)
    )
}

/// Referenced names (element budget) plus a 14 MB `file` (outside the owned budget).
fn names_referenced_file(n: usize) -> String {
    let mappings = referencing("AAAAA", "AAAAC", 149_900, n);
    let short = repeat_join(r#""a""#, 149_900, ",");
    let f = MAX_MAP_BYTES - mappings.len() - short.len() - 512;
    format!(
        r#"{{"version":3,"file":"{}","sources":["a.js"],"names":[{short}],"mappings":"{mappings}"}}"#,
        "f".repeat(f)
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
    let n = 475_000;
    measure("file_fill", n, file_fill(n)).await;
    measure("unknown_string", n, unknown_string(n)).await;
    measure("unknown_keys", n, unknown_keys(n)).await;
    measure("names_referenced_file", n, names_referenced_file(n)).await;
    measure("names_referenced_root", n, names_referenced_root(n)).await;
}

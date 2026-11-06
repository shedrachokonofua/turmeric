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
/// Flat budget: every owned value counts once, as `check_map_elements` does.
fn room(used: usize) -> usize {
    MAX_OWNED_STRING_BYTES - used - 64
}

/// The worst combined shape found so far: every name referenced by its own token,
/// and a sourceRoot filling the rest of the owned budget (one source, so root x 1
/// is the prefix product).
fn names_referenced_root(n: usize) -> String {
    let mappings = referencing("AAAAA", "AAAAC", 149_900, n);
    let short = repeat_join(r#""a""#, 149_900, ",");
    let r = room(149_900 + 4 + mappings.len());
    format!(
        r#"{{"version":3,"sourceRoot":"{}","sources":["a.js"],"names":[{short}],"mappings":"{mappings}"}}"#,
        "r".repeat(r)
    )
}

/// Token-heavy body plus the largest unknown-value load the element budget allows:
/// 74,995 one-member objects under an unknown key (149,990 units, with 6 root members
/// and the one source that is 149,997). With `root`, a sourceRoot fills the owned
/// budget that the mappings text leaves.
fn tokens_unknown(n: usize, root: bool) -> String {
    let m = tokens_lines(n);
    let objects = repeat_join(r#"{"a":0}"#, 74_995, ",");
    let root_member = if root {
        format!(r#""sourceRoot":"{}","#, "r".repeat(room(4 + m.len())))
    } else {
        String::new()
    };
    format!(
        r#"{{"version":3,{root_member}"x":[{objects}],"sources":["a.js"],"names":[],"mappings":"{m}"}}"#
    )
}

async fn measure(label: &str, n: usize, text: String) {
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
        "probe shape={label} n={n} body_mib={:.2} peak_mib={:.2} total_mib={:.2} reason={:?} mapped={}",
        mib(len),
        mib(peak),
        total,
        frame.reason,
        frame.original.is_some(),
    );
}

#[tokio::test]
async fn joint_peak() {
    for n in [400_000, 475_000] {
        measure("tokens_unknown", n, pad(tokens_unknown(n, false))).await;
        measure("tokens_unknown_root", n, pad(tokens_unknown(n, true))).await;
        measure("names_referenced_root", n, pad(names_referenced_root(n))).await;
    }
}

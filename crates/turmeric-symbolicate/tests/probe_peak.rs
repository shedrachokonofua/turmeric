//! Throwaway peak-allocation probe for item 177. Not part of the change.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use turmeric_protocol::ingested::IngestedStackFrame;
use turmeric_symbolicate::{
    Artifacts, DEFAULT_CACHE_BYTES, ErrorInput, MAX_MAP_BYTES, MAX_MAP_ELEMENTS, Reason,
    Symbolicator,
};
use turmeric_telemetry::Metrics;

struct Counting;
static CURRENT: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn grow(bytes: usize) {
    let now = CURRENT.fetch_add(bytes, Relaxed) + bytes;
    PEAK.fetch_max(now, Relaxed);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            grow(layout.size());
        }
        pointer
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            grow(layout.size());
        }
        pointer
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) };
        CURRENT.fetch_sub(layout.size(), Relaxed);
    }
    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let moved = unsafe { System.realloc(pointer, layout, new_size) };
        if !moved.is_null() {
            if new_size >= layout.size() {
                grow(new_size - layout.size());
            } else {
                CURRENT.fetch_sub(layout.size() - new_size, Relaxed);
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

/// A body whose element budget is exactly `cap` units, or `cap + 1` for `tokens_over`.
fn body(shape: &str, cap: usize) -> String {
    match shape {
        // 4 members + sources[0] + names[0] = 6 units, then one unit per separator.
        "tokens" => format!(
            r#"{{"version":3,"sources":["a.js"],"names":["n"],"mappings":"{}"}}"#,
            repeat_join("CAAAA", cap - 6 + 1, ",")
        ),
        "tokens_over" => format!(
            r#"{{"version":3,"sources":["a.js"],"names":["n"],"mappings":"{}"}}"#,
            repeat_join("CAAAA", cap - 6 + 2, ",")
        ),
        // 4 members + sources[0] = 5 units, then one unit per line separator.
        "lines" => format!(
            r#"{{"version":3,"sources":["a.js"],"names":[],"mappings":"{}"}}"#,
            repeat_join("AAAA", cap - 5 + 1, ";")
        ),
        // 4 members + sources[0] + names elements.
        "names" => format!(
            r#"{{"version":3,"sources":["a.js"],"names":[{}],"mappings":""}}"#,
            repeat_join(r#""""#, cap - 5, ",")
        ),
        // 4 members + sources elements.
        "sources" => format!(
            r#"{{"version":3,"sources":[{}],"names":[],"mappings":""}}"#,
            repeat_join(r#""""#, cap - 4, ",")
        ),
        // 4 members + sources[0] + sourcesContent elements.
        "sources_content" => format!(
            r#"{{"version":3,"sources":["a.js"],"sourcesContent":[{}],"mappings":""}}"#,
            repeat_join("null", cap - 5, ",")
        ),
        // 4 members + sources[0] + unknown array elements.
        "unknown_array" => format!(
            r#"{{"version":3,"sources":["a.js"],"x":[{}],"mappings":""}}"#,
            repeat_join("0", cap - 5, ",")
        ),
        // 3 members + unknown object elements.
        "unknown_objects" => format!(
            r#"{{"version":3,"x":[{}],"mappings":""}}"#,
            repeat_join("{}", cap - 3, ",")
        ),
        // 3 members + objects of one member each: two units per object.
        "unknown_pairs" => format!(
            r#"{{"version":3,"x":[{}],"mappings":""}}"#,
            repeat_join(r#"{"a":0}"#, (cap - 3) / 2, ",")
        ),
        // 5 members + sources[0] + sourcesContent[0] + zeros: 7 + zeros units,
        // with one long string filling the rest of the 16 MiB input.
        "string_mix" => {
            let zeros = cap - 7;
            let long = "s".repeat(MAX_MAP_BYTES - 2 * zeros - 300);
            format!(
                r#"{{"version":3,"sources":["a.js"],"x":[{}],"sourcesContent":["{long}"],"mappings":""}}"#,
                repeat_join("0", zeros, ",")
            )
        }
        // 4 members + sources[0] + one unknown string filling the input cap.
        "string_unknown" => {
            let long = "s".repeat(MAX_MAP_BYTES - 300);
            format!(r#"{{"version":3,"sources":["a.js"],"x":"{long}","mappings":""}}"#)
        }
        other => panic!("unknown shape {other}"),
    }
}

async fn measure(shape: &str, cap: usize) {
    let text = body(shape, cap);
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
    println!(
        "probe shape={shape} cap={cap} body_mib={:.2} peak_mib={:.2} reason={:?} mapped={} cache_bytes={}",
        len as f64 / 1048576.0,
        peak as f64 / 1048576.0,
        frame.reason,
        frame.original.is_some(),
        symbolicator.cache_bytes(),
    );
}

#[tokio::test]
async fn peak_by_shape() {
    let cap = MAX_MAP_ELEMENTS;
    for shape in [
        "tokens",
        "lines",
        "names",
        "sources",
        "sources_content",
        "unknown_array",
        "unknown_objects",
        "unknown_pairs",
        "string_mix",
        "string_unknown",
    ] {
        measure(shape, cap).await;
    }
    for shape in ["tokens", "names", "unknown_array", "unknown_objects"] {
        measure(shape, cap / 2).await;
    }
    measure("tokens_over", cap).await;
}

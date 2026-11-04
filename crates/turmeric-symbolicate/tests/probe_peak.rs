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

/// Bytes glibc takes for a request: a 16-byte chunk grain with an 8-byte
/// header and 32-byte minimum below the mmap threshold, whole pages above it.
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

/// A body whose element budget is exactly `cap` units, or `cap + 1` for `tokens_over`.
/// Long-string shapes fill the 16 MiB input and cost a few units.
fn body(shape: &str, cap: usize) -> String {
    let input = MAX_MAP_BYTES;
    match shape {
        "tokens" => format!(
            r#"{{"version":3,"sources":["a.js"],"names":["n"],"mappings":"{}"}}"#,
            repeat_join("CAAAA", cap - 6 + 1, ",")
        ),
        "tokens_over" => format!(
            r#"{{"version":3,"sources":["a.js"],"names":["n"],"mappings":"{}"}}"#,
            repeat_join("CAAAA", cap - 6 + 2, ",")
        ),
        "tokens_named" => {
            let names = cap / 2;
            let tokens = cap - 5 - names + 1;
            format!(
                r#"{{"version":3,"sources":["a.js"],"names":[{}],"mappings":"{}"}}"#,
                repeat_join(r#""a""#, names, ","),
                repeat_join("AAAAC", tokens, ",")
            )
        }
        "lines" => format!(
            r#"{{"version":3,"sources":["a.js"],"names":[],"mappings":"{}"}}"#,
            repeat_join("AAAA", cap - 5 + 1, ";")
        ),
        "names" => format!(
            r#"{{"version":3,"sources":["a.js"],"names":[{}],"mappings":""}}"#,
            repeat_join(r#""""#, cap - 5, ",")
        ),
        "names_short" => format!(
            r#"{{"version":3,"sources":["a.js"],"names":[{}],"mappings":""}}"#,
            repeat_join(r#""a""#, cap - 5, ",")
        ),
        "sources" => format!(
            r#"{{"version":3,"sources":[{}],"names":[],"mappings":""}}"#,
            repeat_join(r#""""#, cap - 4, ",")
        ),
        "sources_short" => format!(
            r#"{{"version":3,"sources":[{}],"names":[],"mappings":""}}"#,
            repeat_join(r#""a""#, cap - 4, ",")
        ),
        "sources_content" => format!(
            r#"{{"version":3,"sources":["a.js"],"sourcesContent":[{}],"mappings":""}}"#,
            repeat_join("null", cap - 5, ",")
        ),
        "sources_content_short" => format!(
            r#"{{"version":3,"sources":["a.js"],"sourcesContent":[{}],"mappings":""}}"#,
            repeat_join(r#""a""#, cap - 5, ",")
        ),
        "unknown_array" => format!(
            r#"{{"version":3,"sources":["a.js"],"x":[{}],"mappings":""}}"#,
            repeat_join("0", cap - 5, ",")
        ),
        "unknown_short_strings" => format!(
            r#"{{"version":3,"sources":["a.js"],"x":[{}],"mappings":""}}"#,
            repeat_join(r#""a""#, cap - 5, ",")
        ),
        "unknown_objects" => format!(
            r#"{{"version":3,"x":[{}],"mappings":""}}"#,
            repeat_join("{}", cap - 3, ",")
        ),
        "unknown_pairs" => format!(
            r#"{{"version":3,"x":[{}],"mappings":""}}"#,
            repeat_join(r#"{"a":0}"#, (cap - 3) / 2, ",")
        ),
        "pairs_and_copy" => {
            let objects = (cap - 5) / 2;
            let long = "s".repeat(input - 9 * objects - 200);
            format!(
                r#"{{"version":3,"x":[{}],"sourcesContent":["{long}"],"mappings":""}}"#,
                repeat_join(r#"{"a":0}"#, objects, ",")
            )
        }
        "pairs_and_root" => {
            let objects = (cap - 7) / 2;
            let long = "s".repeat(input - 9 * objects - 250);
            format!(
                r#"{{"version":3,"x":[{}],"sourceRoot":"{long}","sources":["a.js"],"names":[],"mappings":"AAAA"}}"#,
                repeat_join(r#"{"a":0}"#, objects, ",")
            )
        }
        "pairs_and_referenced_source" => {
            let objects = (cap - 6) / 2;
            let long = "s".repeat(input - 9 * objects - 250);
            format!(
                r#"{{"version":3,"x":[{}],"sources":["{long}"],"names":[],"mappings":"AAAA"}}"#,
                repeat_join(r#"{"a":0}"#, objects, ",")
            )
        }
        "root_long" => {
            let long = "s".repeat(input - 200);
            format!(
                r#"{{"version":3,"sourceRoot":"{long}","sources":["a.js"],"names":[],"mappings":"AAAA"}}"#
            )
        }
        "sources_string" => {
            let long = "s".repeat(input - 200);
            format!(r#"{{"version":3,"sources":["{long}"],"names":[],"mappings":""}}"#)
        }
        "sources_string_referenced" => {
            let long = "s".repeat(input - 200);
            format!(r#"{{"version":3,"sources":["{long}"],"names":[],"mappings":"AAAA"}}"#)
        }
        "names_string" => {
            let long = "s".repeat(input - 200);
            format!(r#"{{"version":3,"sources":["a.js"],"names":["{long}"],"mappings":""}}"#)
        }
        "names_string_referenced" => {
            let long = "s".repeat(input - 200);
            format!(r#"{{"version":3,"sources":["a.js"],"names":["{long}"],"mappings":"AAAAA"}}"#)
        }
        "mappings_string" => {
            let long = "A".repeat(input - 200);
            format!(r#"{{"version":3,"sources":["a.js"],"names":[],"mappings":"{long}"}}"#)
        }
        "string_mix" => {
            let zeros = cap - 7;
            let long = "s".repeat(input - 2 * zeros - 300);
            format!(
                r#"{{"version":3,"sources":["a.js"],"x":[{}],"sourcesContent":["{long}"],"mappings":""}}"#,
                repeat_join("0", zeros, ",")
            )
        }
        "string_unknown" => {
            let long = "s".repeat(input - 300);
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
    println!("probe cap={cap}");
    for shape in [
        "tokens",
        "tokens_named",
        "lines",
        "names",
        "names_short",
        "sources",
        "sources_short",
        "sources_content",
        "sources_content_short",
        "unknown_array",
        "unknown_short_strings",
        "unknown_objects",
        "unknown_pairs",
        "pairs_and_copy",
        "pairs_and_root",
        "pairs_and_referenced_source",
        "root_long",
        "sources_string",
        "sources_string_referenced",
        "names_string",
        "names_string_referenced",
        "mappings_string",
        "string_mix",
        "string_unknown",
    ] {
        measure(shape, cap).await;
    }
    measure("tokens_over", cap).await;
}

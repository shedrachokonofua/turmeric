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

async fn measure(name: &str, text: String, bytes_of_string: usize) {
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
        "probe field={name} body_bytes={len} string_bytes={bytes_of_string} peak_mib={:.2} copies={:.2} reason={:?} mapped={}",
        peak as f64 / 1048576.0,
        peak as f64 / bytes_of_string as f64,
        frame.reason,
        frame.original.is_some(),
    );
}

#[tokio::test]
async fn copies_by_field() {
    // Each body holds one 4 MiB-minus-64 string in one field; the rest is minimal.
    let s = 4 * 1024 * 1024 - 64;
    let text = "x".repeat(s);
    measure(
        "sourceRoot",
        format!(r#"{{"version":3,"sourceRoot":"{text}","sources":["a.js"],"names":[],"mappings":"AAAA"}}"#),
        s,
    )
    .await;
    measure(
        "sources_referenced",
        format!(r#"{{"version":3,"sources":["{text}"],"names":[],"mappings":"AAAA"}}"#),
        s,
    )
    .await;
    measure(
        "sources_unreferenced",
        format!(r#"{{"version":3,"sources":["{text}"],"names":[],"mappings":""}}"#),
        s,
    )
    .await;
    measure(
        "names_referenced",
        format!(r#"{{"version":3,"sources":["a.js"],"names":["{text}"],"mappings":"AAAAC"}}"#),
        s,
    )
    .await;
    measure(
        "sourcesContent",
        format!(r#"{{"version":3,"sources":["a.js"],"sourcesContent":["{text}"],"names":[],"mappings":""}}"#),
        s,
    )
    .await;
    measure(
        "file",
        format!(r#"{{"version":3,"file":"{text}","sources":["a.js"],"names":[],"mappings":""}}"#),
        s,
    )
    .await;
    measure(
        "unknown_key_value",
        format!(r#"{{"version":3,"x":"{text}","sources":["a.js"],"names":[],"mappings":""}}"#),
        s,
    )
    .await;
}

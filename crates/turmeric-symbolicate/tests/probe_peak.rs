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

async fn measure(label: &str, text: String) {
    let body_bytes = text.len();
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
    let total = 25.15 + 8.0 + mib(body_bytes) + mib(peak);
    println!(
        "probe shape={label} body_mib={:.2} peak_mib={:.2} total_mib={:.2} reason={:?}",
        mib(body_bytes),
        mib(peak),
        total,
        frame.reason
    );
}

/// A body of exactly the raw cap carrying `value` at `key`, padded with whitespace.
fn body(key: &str, value: &str) -> String {
    let mut body = format!(r#"{{"version":3,"{key}":{value},"mappings":""}}"#);
    let missing = MAX_MAP_BYTES - body.len();
    body.extend(std::iter::repeat_n(' ', missing));
    body
}

#[tokio::test]
async fn root_and_unknown_shapes() {
    let text = "\u{7f}".repeat(MAX_MAP_BYTES - 4);
    measure("root_string", format!(r#""{text}""#)).await;
    measure("root_string_junk", format!(")]}}'\n\"{text}\"")).await;
    // security@e0172ab.0.1 shape: many unknown members holding borrowable strings.
    let value = "a".repeat(100);
    let mut members = String::new();
    for i in 0..100_000 {
        members.push_str(&format!(r#""k{i}":"{value}","#));
    }
    measure(
        "unknown_ascii_100k",
        format!(r#"{{"version":3,{members}"mappings":""}}"#),
    )
    .await;
    // The same shape with escapes, which serde_json cannot borrow.
    let escaped = "\\u007f".repeat(100);
    let mut members = String::new();
    for i in 0..25_000 {
        members.push_str(&format!(r#""k{i}":"{escaped}","#));
    }
    measure(
        "unknown_escaped_25k",
        format!(r#"{{"version":3,{members}"mappings":""}}"#),
    )
    .await;
    // Element-cap many unknown members with one-byte strings.
    let mut members = String::new();
    for i in 0..149_990 {
        members.push_str(&format!(r#""k{i}":"x","#));
    }
    measure(
        "unknown_one_byte_150k",
        format!(r#"{{"version":3,{members}"mappings":""}}"#),
    )
    .await;
    // Control: the typed-key string shape stays rejected cheaply.
    let quoted = format!(r#""{text}""#);
    measure("version_string", body("version", &quoted)).await;
}

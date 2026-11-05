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

/// Tokens `n`, each on its own line (worst per token: one `Line` each).
fn tokens_per_line(n: usize) -> String {
    if n == 0 {
        return String::new();
    }
    let mut text = String::with_capacity(2 * n - 1);
    for index in 0..n {
        if index > 0 {
            text.push(';');
        }
        text.push('A');
    }
    text
}

fn body(shape: &str, tokens: usize) -> String {
    let input = MAX_MAP_BYTES;
    let string_cap = MAX_OWNED_STRING_BYTES;
    match shape {
        // The worst body: 74,996 one-member objects (149,992 element units), a
        // one-element `sources` array and six root members: 149,999 units.
        // Tokens on their own lines, `sourcesContent` filling the string budget.
        "worst" => {
            let objects = 74_996;
            let mappings = tokens_per_line(tokens);
            let fill = string_cap
                .saturating_sub(mappings.len() + 4)
                .min(input.saturating_sub(9 * objects + mappings.len() + 200));
            format!(
                r#"{{"version":3,"x":[{}],"sources":["a.js"],"sourcesContent":["{}"],"names":[],"mappings":"{mappings}"}}"#,
                repeat_join(r#"{"a":0}"#, objects, ","),
                "s".repeat(fill)
            )
        }
        // Tokens alone, each on its own line.
        "tokens_lines" => format!(
            r#"{{"version":3,"sources":["a.js"],"names":[],"mappings":"{}"}}"#,
            tokens_per_line(tokens)
        ),
        // A 4 MiB string plus the token budget.
        "tokens_and_string" => {
            let mappings = tokens_per_line(tokens);
            let fill = string_cap.saturating_sub(mappings.len() + 4);
            format!(
                r#"{{"version":3,"sources":["a.js"],"sourcesContent":["{}"],"names":[],"mappings":"{mappings}"}}"#,
                "s".repeat(fill)
            )
        }
        // A long root next to many sources: bounded by root times count.
        "root_and_sources" => {
            let sources = repeat_join(r#""a""#, 149_000, ",");
            let root = "r".repeat(string_cap.saturating_sub(sources.len() + 64));
            format!(
                r#"{{"version":3,"sourceRoot":"{root}","sources":[{sources}],"names":[],"mappings":"AAAA"}}"#
            )
        }
        other => panic!("unknown shape {other}"),
    }
}

async fn measure(shape: &str, tokens: usize) {
    let text = body(shape, tokens);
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
    // baseline 25.15 + 8 MiB cache + body + parse peak
    let total = 25.15 + 8.0 + len as f64 / 1048576.0 + peak as f64 / 1048576.0;
    println!(
        "probe shape={shape} tokens={tokens} body_mib={:.2} peak_mib={:.2} total_mib={:.2} reason={:?} cache_bytes={}",
        len as f64 / 1048576.0,
        peak as f64 / 1048576.0,
        total,
        frame.reason,
        symbolicator.cache_bytes(),
    );
}

#[tokio::test]
async fn peak_by_shape() {
    println!("probe token_cap={MAX_MAP_TOKENS} string_cap={MAX_OWNED_STRING_BYTES}");
    measure("root_and_sources", 1).await;
    for tokens in [
        MAX_MAP_TOKENS,
        1_500_000,
        1_000_000,
        750_000,
        650_000,
        600_000,
        550_000,
        500_000,
    ] {
        measure("tokens_lines", tokens).await;
    }
    for tokens in [750_000, 650_000, 600_000, 550_000, 500_000, 400_000] {
        measure("worst", tokens).await;
    }
}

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

/// Tokens `n` on one line (`A,A,...`) or one per line (`A;A;...`).
fn tokens_line(n: usize, separator: char) -> String {
    if n == 1 {
        return "A".into();
    }
    let mut text = repeat_join("A", n, &separator.to_string());
    text
}

fn body(shape: &str, tokens: usize) -> String {
    let input = MAX_MAP_BYTES;
    let string_cap = MAX_OWNED_STRING_BYTES;
    match shape {
        // One-field tokens on one line: `n - 1` commas.
        "tokens_comma" => format!(
            r#"{{"version":3,"sources":["a.js"],"names":[],"mappings":"{}"}}"#,
            tokens_line(tokens, ',')
        ),
        // One-field tokens on their own lines: `n - 1` semicolons, 2 bytes each.
        "tokens_lines" => format!(
            r#"{{"version":3,"sources":["a.js"],"names":[],"mappings":"{}"}}"#,
            tokens_line(tokens, ';')
        ),
        // 4-field tokens on their own lines: 5 bytes each.
        "tokens_sources" => format!(
            r#"{{"version":3,"sources":["a.js"],"names":[],"mappings":"{}"}}"#,
            repeat_join("AAAA", tokens, ";")
        ),
        // 5-field tokens on their own lines: 6 bytes each.
        "tokens_named" => format!(
            r#"{{"version":3,"sources":["a.js"],"names":["n"],"mappings":"{}"}}"#,
            repeat_join("AAAAA", tokens, ";")
        ),
        // `tokens` separators plus a sourcesContent string that fills the
        // owned-string budget.
        "tokens_and_string" => {
            let text = tokens_line(tokens, ',');
            let fill = string_cap
                .saturating_sub(text.len() + 64)
                .min(input.saturating_sub(text.len() + 200));
            format!(
                r#"{{"version":3,"sources":["a.js"],"sourcesContent":["{}"],"names":[],"mappings":"{text}"}}"#,
                "s".repeat(fill)
            )
        }
        // 150,000 distinct referenced sources plus a long sourceRoot.
        "sources_and_root" => {
            let sources = repeat_join(r#""a""#, 149_000, ",");
            let root = "r".repeat(string_cap.saturating_sub(sources.len() + 64));
            format!(
                r#"{{"version":3,"sourceRoot":"{root}","sources":[{sources}],"names":[],"mappings":"AAAA"}}"#
            )
        }
        // The full worst case: tokens, a 150,000-element sources array, and a
        // string that fills what the other two leave of the string budget.
        "worst" => {
            let sources = repeat_join(r#""a""#, 149_000, ",");
            let room = string_cap.saturating_sub(sources.len() + 64);
            let tokens_text = tokens_line(tokens, ',');
            if tokens_text.len() >= room {
                format!(
                    r#"{{"version":3,"sources":[{sources}],"names":[],"mappings":"{tokens_text}"}}"#
                )
            } else {
                let root = "r".repeat(room - tokens_text.len());
                format!(
                    r#"{{"version":3,"sourceRoot":"{root}","sources":[{sources}],"names":[],"mappings":"{tokens_text}"}}"#
                )
            }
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
    println!(
        "probe shape={shape} tokens={tokens} body_mib={:.2} peak_mib={:.2} reason={:?} mapped={} cache_bytes={}",
        len as f64 / 1048576.0,
        peak as f64 / 1048576.0,
        frame.reason,
        frame.original.is_some(),
        symbolicator.cache_bytes(),
    );
}

#[tokio::test]
async fn peak_by_shape() {
    println!(
        "probe token_cap={MAX_MAP_TOKENS} string_cap={MAX_OWNED_STRING_BYTES}"
    );
    for tokens in [MAX_MAP_TOKENS, 1_250_000, 750_000, 500_000] {
        measure("tokens_comma", tokens).await;
    }
    for shape in ["tokens_lines", "tokens_sources", "tokens_named"] {
        measure(shape, (MAX_OWNED_STRING_BYTES / 6).min(MAX_MAP_TOKENS)).await;
    }
    for tokens in [MAX_MAP_TOKENS, 750_000, 500_000] {
        measure("tokens_and_string", tokens).await;
    }
    measure("sources_and_root", 1).await;
    for tokens in [MAX_MAP_TOKENS, 750_000, 500_000] {
        measure("worst", tokens).await;
    }
}

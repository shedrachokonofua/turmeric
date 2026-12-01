//! Replay redaction and project-scoped content-addressed asset extraction.
//! References retain URI representation, not payloads; shared objects contain
//! only decoded bytes after the text privacy floor. See `spec/replay.md`.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::redact::redact_text;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtractedAsset {
    pub key: String,
    pub hash: String,
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DedupeOutcome {
    pub events: Value,
    pub assets: BTreeMap<String, ExtractedAsset>,
    pub extracted_bytes: u64,
}

/// Most assets one replay chunk may extract. Each asset costs one object
/// HEAD at admission and, when new, one PUT at storage; the 8 MiB decompressed
/// cap alone still allows tens of thousands of minimum-size assets.
pub const MAX_CHUNK_ASSETS: usize = 1024;

// A data URI in a CSS url() cannot contain an unescaped quote, whitespace or
// closing parenthesis. Attribute data URIs are handled as a whole instead.
static CSS_URI: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"data:[^\s\"')]+"#).expect("constant regex"));
static REFERENCE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"asset:assets/[a-z0-9_-]+/[a-f0-9]{64}#[A-Za-z0-9_-]+").expect("constant regex")
});

#[derive(Serialize, Deserialize)]
struct Representation {
    header: String,
    // Percent encoding: one character per decoded byte, r = literal, and
    // 0..3 = percent-encoded with the two hex digits' lowercase bits.
    // Base64: original whitespace positions, plus whether padding was present.
    percent: Option<String>,
    whitespace: Vec<(usize, char)>,
    padded: bool,
}

pub fn dedupe(project_id: &str, events: &Value, min_bytes: usize) -> DedupeOutcome {
    let mut out = DedupeOutcome {
        events: events.clone(),
        assets: BTreeMap::new(),
        extracted_bytes: 0,
    };
    // Invalid project ids must never create references outside a tenant prefix.
    if !crate::valid_project_id(project_id) {
        return out;
    }
    let mut events = std::mem::take(&mut out.events);
    walk(project_id, &mut events, min_bytes, &mut out);
    out.events = events;
    out
}

fn walk(project: &str, value: &mut Value, min: usize, out: &mut DedupeOutcome) {
    match value {
        Value::Array(items) => {
            for item in items {
                walk(project, item, min, out);
            }
        }
        Value::Object(map) => {
            if let Some(Value::String(css)) = map.remove("_cssText") {
                let css = text(project, &css, min, out);
                if css.len() >= min {
                    let key = record(project, css.into_bytes(), out);
                    map.insert("_cssRef".into(), Value::String(key));
                } else {
                    map.insert("_cssText".into(), Value::String(css));
                }
            }
            for (key, value) in map {
                if key != "_cssRef" && key != "_cssText" {
                    walk(project, value, min, out);
                }
            }
        }
        Value::String(value) => *value = text(project, value, min, out),
        _ => {}
    }
}

fn text(project: &str, value: &str, min: usize, out: &mut DedupeOutcome) -> String {
    if value.starts_with("data:")
        && let Some(uri) = uri(project, value, min, out)
    {
        return uri;
    }
    let mut result = String::with_capacity(value.len());
    let mut end = 0;
    // Generated hashes and URI metadata are not source text: redacting them
    // would corrupt references and otherwise unchanged binary data URIs.
    for matched in CSS_URI.find_iter(value) {
        result.push_str(&redact_text(&value[end..matched.start()]));
        match uri(project, matched.as_str(), min, out) {
            Some(reference) => result.push_str(&reference),
            None => result.push_str(&redact_text(matched.as_str())),
        }
        end = matched.end();
    }
    result.push_str(&redact_text(&value[end..]));
    result
}

fn uri(project: &str, value: &str, min: usize, out: &mut DedupeOutcome) -> Option<String> {
    let (header, payload) = value.strip_prefix("data:")?.split_once(',')?;
    let mime = header.split(';').next()?.to_ascii_lowercase();
    if !(mime.starts_with("image/")
        || mime.starts_with("font/")
        || mime.starts_with("application/font-")
        || mime.starts_with("application/x-font-")
        || mime == "application/octet-stream"
        || mime.starts_with("text/"))
    {
        return None;
    }
    let base64 = header
        .split(';')
        .any(|part| part.eq_ignore_ascii_case("base64"));
    let mut repr = Representation {
        header: header.into(),
        percent: None,
        whitespace: Vec::new(),
        padded: true,
    };
    let bytes = if base64 {
        let mut compact = String::new();
        for ch in payload.chars() {
            if ch.is_ascii_whitespace() {
                repr.whitespace.push((compact.len(), ch));
            } else {
                compact.push(ch);
            }
        }
        repr.padded = compact.ends_with('=');
        base64::engine::general_purpose::STANDARD_PAD_INDIFFERENT
            .decode(compact)
            .ok()?
    } else {
        let mut bytes = Vec::new();
        let mut layout = String::new();
        let input = payload.as_bytes();
        let mut i = 0;
        while i < input.len() {
            if input[i] == b'%' {
                let pair = input.get(i + 1..i + 3)?;
                let byte = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
                bytes.push(byte);
                let flags = u8::from(pair[0].is_ascii_lowercase()) * 2
                    + u8::from(pair[1].is_ascii_lowercase());
                layout.push(char::from(b'0' + flags));
                i += 3;
            } else {
                bytes.push(input[i]);
                layout.push('r');
                i += 1;
            }
        }
        repr.percent = Some(layout);
        bytes
    };
    // Decode before redaction even below the extraction threshold. SVG, CSS,
    // and mislabeled UTF-8 assets otherwise bypass the shared-asset PII floor.
    let sanitized = match std::str::from_utf8(&bytes) {
        Ok(text) => redact_text(text).into_bytes(),
        Err(_) => bytes.clone(),
    };
    if sanitized != bytes {
        repr.whitespace.clear();
        repr.percent = (!base64).then(|| "0".repeat(sanitized.len()));
    }
    if sanitized.len() < min {
        return render(&sanitized, &repr);
    }
    let key = record(project, sanitized, out);
    let metadata = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&repr).ok()?);
    Some(format!("asset:{key}#{metadata}"))
}

fn record(project: &str, bytes: Vec<u8>, out: &mut DedupeOutcome) -> String {
    let mut hash = String::with_capacity(64);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for byte in Sha256::digest(&bytes) {
        hash.push(char::from(HEX[usize::from(byte >> 4)]));
        hash.push(char::from(HEX[usize::from(byte & 15)]));
    }
    let key = format!("assets/{project}/{hash}");
    out.extracted_bytes = out.extracted_bytes.saturating_add(bytes.len() as u64);
    out.assets
        .entry(key.clone())
        .or_insert_with(|| ExtractedAsset {
            key: key.clone(),
            hash,
            bytes,
        });
    key
}

fn render(bytes: &[u8], repr: &Representation) -> Option<String> {
    let payload = if let Some(layout) = &repr.percent {
        if layout.len() != bytes.len() {
            return None;
        }
        let mut payload = Vec::new();
        for (&byte, mode) in bytes.iter().zip(layout.bytes()) {
            if mode == b'r' {
                payload.push(byte);
            } else {
                let flags = mode.checked_sub(b'0')?;
                if flags > 3 {
                    return None;
                }
                payload.push(b'%');
                let digits = format!("{byte:02X}").into_bytes();
                payload.push(if flags & 2 != 0 {
                    digits[0].to_ascii_lowercase()
                } else {
                    digits[0]
                });
                payload.push(if flags & 1 != 0 {
                    digits[1].to_ascii_lowercase()
                } else {
                    digits[1]
                });
            }
        }
        String::from_utf8(payload).ok()?
    } else {
        let encoded = if repr.padded {
            STANDARD.encode(bytes)
        } else {
            base64::engine::general_purpose::STANDARD_NO_PAD.encode(bytes)
        };
        let mut payload = String::new();
        let mut spaces = repr.whitespace.iter().peekable();
        for i in 0..=encoded.len() {
            while spaces.peek().is_some_and(|(at, _)| *at == i) {
                payload.push(spaces.next()?.1);
            }
            if let Some(&ch) = encoded.as_bytes().get(i) {
                payload.push(char::from(ch));
            }
        }
        if spaces.next().is_some() {
            return None;
        }
        payload
    };
    Some(format!("data:{},{payload}", repr.header))
}

/// Restores assets; missing objects leave their references intact.
pub fn reinline(events: &mut Value, lookup: &dyn Fn(&str) -> Option<Vec<u8>>) {
    match events {
        Value::Array(items) => {
            for item in items {
                reinline(item, lookup);
            }
        }
        Value::Object(map) => {
            if let Some(key) = map.get("_cssRef").and_then(Value::as_str)
                && let Some(bytes) = lookup(key)
                && let Ok(css) = String::from_utf8(bytes)
            {
                map.remove("_cssRef");
                map.insert("_cssText".into(), Value::String(css));
            }
            for value in map.values_mut() {
                reinline(value, lookup);
            }
        }
        Value::String(text) => {
            *text = REFERENCE
                .replace_all(text, |caps: &regex::Captures<'_>| {
                    let reference = &caps[0];
                    let restored = (|| {
                        let (key, metadata) = reference.strip_prefix("asset:")?.split_once('#')?;
                        let repr: Representation =
                            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(metadata).ok()?).ok()?;
                        render(&lookup(key)?, &repr)
                    })();
                    restored.unwrap_or_else(|| reference.into())
                })
                .into_owned();
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn exact_mime_encoding_and_css_font_round_trip() {
        let events = json!([{
            "_cssText": "@font-face{src:url('data:font/woff2;base64,AAECAw==')}",
            "src": "data:image/svg+xml;charset=UTF-8,%3csvg%3E+%3C/svg%3e",
            "other": "data:image/png;base64,AAEC\nAw==",
            "unpadded": "data:font/woff;base64,AQI"
        }]);
        let out = dedupe("dev", &events, 1);
        assert!(out.assets.values().any(|asset| asset.bytes == [0, 1, 2, 3]));
        assert!(
            out.assets
                .values()
                .any(|asset| String::from_utf8_lossy(&asset.bytes).contains("asset:assets/dev/"))
        );
        let mut restored = out.events.clone();
        reinline(&mut restored, &|key| {
            out.assets.get(key).map(|a| a.bytes.clone())
        });
        assert_eq!(restored, events);
    }

    #[test]
    fn css_references_with_digit_runs_round_trip_without_bypassing_redaction() {
        let css = "@font-face{src:url(data:font/woff;base64,Zm9udC1maXh0dXJlLTEy)}";
        let events = json!([{
            "_cssText": css,
            "style": format!("{css}/* ada@example.com 123456789 */")
        }]);
        let out = dedupe("dev", &events, 1);
        let mut restored = out.events.clone();
        reinline(&mut restored, &|key| {
            out.assets.get(key).map(|a| a.bytes.clone())
        });
        assert_eq!(restored[0]["_cssText"], css);
        assert_eq!(
            restored[0]["style"],
            format!("{css}/* [REDACTED:email] [REDACTED:digits] */")
        );
    }

    #[test]
    fn decoded_text_is_redacted_above_and_below_threshold() {
        for threshold in [1, 4096] {
            let svg = "<svg>ada@example.com</svg>";
            let events = json!([{
                "src": format!("data:image/svg+xml;base64,{}", STANDARD.encode(svg)),
                "style": "url(data:image/svg+xml,%3Csvg%3Eada%40example.com%3C/svg%3E)",
                "textContent": "ada@example.com"
            }]);
            let out = dedupe("dev", &events, threshold);
            for asset in out.assets.values() {
                assert!(!String::from_utf8_lossy(&asset.bytes).contains("ada@example.com"));
            }
            let mut restored = out.events.clone();
            reinline(&mut restored, &|key| {
                out.assets.get(key).map(|a| a.bytes.clone())
            });
            assert_eq!(
                restored[0]["src"],
                format!(
                    "data:image/svg+xml;base64,{}",
                    STANDARD.encode("<svg>[REDACTED:email]</svg>")
                )
            );
            assert_eq!(restored[0]["textContent"], "[REDACTED:email]");
        }
    }

    #[test]
    fn dedupe_shares_bytes_not_uri_metadata_and_scopes_projects() {
        let events =
            json!([{"src":"data:image/png;base64,AQID", "font":"data:font/woff,%01%02%03"}]);
        let out = dedupe("dev", &events, 3);
        assert_eq!(out.assets.len(), 1);
        assert_eq!(out.extracted_bytes, 6);
        assert_ne!(
            out.assets.keys().next(),
            dedupe("other", &events, 3).assets.keys().next()
        );
        let mut missing = out.events.clone();
        reinline(&mut missing, &|_| None);
        assert_eq!(missing, out.events);
        let below = dedupe("dev", &events, 4);
        assert_eq!(below.events, events);
        assert!(below.assets.is_empty());
    }
}

//! Redaction floor applied to text and URLs before they are stored. Each rule
//! replaces its match with a stable `[REDACTED:<kind>]` token. Every rule's
//! output is one of those tokens, which no rule matches, so both functions are
//! idempotent: `f(f(x)) == f(x)`.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use regex::{Captures, Regex};
use url::form_urlencoded;

const OAUTH_PARAMS: &[&str] = &[
    "code",
    "state",
    "access_token",
    "id_token",
    "refresh_token",
    "token",
    "client_secret",
    "password",
    "session_state",
];

static EMAIL: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}").expect("email"));

static JWT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"eyJ[A-Za-z0-9_-]*\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+").expect("jwt")
});

// ASCII digits and an ASCII word boundary, matching the TS reference: a card
// after a non-ASCII letter still redacts (`é4539 …`). Digit runs are Unicode
// decimal digits, as in the TS `\p{Nd}` class.
static CARD: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?-u:\b)[0-9](?:[ \t-]*[0-9]){12,18}(?-u:\b)").expect("card"));

static DIGITS: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\d{9,}").expect("digits"));

// Walks candidate quotes once. An unanchored field regex retries every escaped
// quote across the rest of a raw URL, which is quadratic before the OAuth pass
// can collapse that suffix. Decoding the key covers escaped names such as
// access_\u0074oken.
fn redact_json_oauth(input: &str) -> std::borrow::Cow<'_, str> {
    let bytes = input.as_bytes();
    let mut out = String::new();
    let mut copied = 0;
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at] != b'"' {
            at += 1;
            continue;
        }
        let Some(key_end) = json_string_end(bytes, at) else {
            at += 1;
            continue;
        };
        let mut i = key_end;
        while i < bytes.len() && matches!(bytes[i], b' ' | b'\t' | b'\n' | b'\r') {
            i += 1;
        }
        if bytes.get(i) != Some(&b':') {
            at = key_end;
            continue;
        }
        i += 1;
        while i < bytes.len() && matches!(bytes[i], b' ' | b'\t' | b'\n' | b'\r') {
            i += 1;
        }
        let Some(value_end) = json_string_end(bytes, i) else {
            at = key_end;
            continue;
        };
        let denied = serde_json::from_str::<String>(&input[at..key_end])
            .is_ok_and(|key| OAUTH_PARAMS.contains(&key.as_str()));
        if !denied {
            at = key_end;
            continue;
        }
        if out.is_empty() {
            out.reserve(input.len());
        }
        out.push_str(&input[copied..i]);
        out.push_str("\"[REDACTED:oauth]\"");
        copied = value_end;
        at = value_end;
    }
    if copied == 0 {
        std::borrow::Cow::Borrowed(input)
    } else {
        out.push_str(&input[copied..]);
        std::borrow::Cow::Owned(out)
    }
}

/// End of the JSON string opening at `at`, or `None` when it does not close.
fn json_string_end(bytes: &[u8], at: usize) -> Option<usize> {
    if bytes.get(at) != Some(&b'"') {
        return None;
    }
    let mut i = at + 1;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i += 2,
            b'"' => return Some(i + 1),
            _ => i += 1,
        }
    }
    None
}

/// Replaces emails, JWTs, OAuth parameter values, Luhn-valid card numbers and
/// digit runs of nine or more in `input`. OAuth runs first so a secret is
/// replaced before the token rules see its parts. The rules after it run in
/// that order, so a card number is not partially consumed by the digit rule.
pub fn redact_text(input: &str) -> String {
    let masked = redact_json_oauth(input);
    redact_text_with(&masked, is_json(&masked))
}

/// The text rules over the OAuth value spans of `input`: JSON credential
/// fields are masked first, then the spans, then the encoded-email walk,
/// JWTs, cards and digit runs.
fn redact_text_with(input: &str, json: bool) -> String {
    apply_text_rules(&apply_edits(input, &mut oauth_edits(input, true, json)))
}

/// Replaces the userinfo and the OAuth parameter values of every URL in the
/// input, then applies the text rules, which also redact percent-encoded
/// emails. Both scans work on the text, not the parsed URL, so they hold for
/// inputs `Url::parse` rejects, and run before the text pass, which can
/// rewrite the authority into something unparseable. They take their spans
/// over the same JSON-masked value and apply as one union, so an embedded URL
/// in a query keeps neither its credential nor its authority text. A value
/// that is itself JSON uses the quote-bounded floor, so an OAuth value ends
/// at the JSON string's closing quote instead of consuming a later field.
pub fn redact_url(input: &str) -> String {
    let masked = redact_json_oauth(input);
    let json = is_json(&masked);
    let mut edits = userinfo_edits(&masked, false, json);
    edits.extend(oauth_edits(&masked, false, json));
    apply_text_rules(&apply_edits(&masked, &mut edits))
}

/// A non-denied header value. JSON credential fields are masked first, then
/// the userinfo and OAuth scans take their spans as one conservative union
/// over that same masked value, the OAuth scan in quote mode so a later JSON
/// field bounds it, so neither scan can delete the `@` or the `&key=` the
/// other needs: the authority ends at `/`, whitespace, `?`, `#` or a quote,
/// not at `&`, so a password that itself contains `&` is still stripped. The
/// value then takes the text rules, including the encoded-email walk, so a
/// header is redacted like the same string in a URL or body.
fn redact_header_value(value: &str) -> String {
    let masked = redact_json_oauth(value);
    let json = is_json(&masked);
    let mut edits = userinfo_edits(&masked, true, json);
    edits.extend(oauth_edits(&masked, false, true));
    let unioned = apply_edits(&masked, &mut edits);
    redact_text_with(&unioned, is_json(&unioned))
}

/// The encoded pass runs before [`EMAIL`]: `%2F` ends a local part only while
/// it is still encoded, and `EMAIL`'s class accepts a raw `%` and would
/// swallow it.
fn apply_text_rules(input: &str) -> String {
    let text = redact_encoded_emails(input);
    let text = EMAIL.replace_all(&text, "[REDACTED:email]");
    let text = JWT.replace_all(&text, "[REDACTED:jwt]");
    let text = CARD.replace_all(&text, |caps: &Captures| redact_if_card(&caps[0]));
    DIGITS.replace_all(&text, "[REDACTED:digits]").into_owned()
}

/// `%40` is an encoded `@`, and a raw `@` whose domain contains an encoded byte
/// is invisible to [`EMAIL`] too. The local part takes only escapes that decode
/// to an address character, so an encoded delimiter such as `%2F` stays as
/// written. The candidate scan visits each delimiter once, and the backward
/// walk stops at the previous non-address character: a regex over the same
/// class retries an unbroken run that never reaches the delimiter, which is
/// quadratic on an opaque header. This is the only encoded-email pass: text,
/// URL and header values all reach it through the text floor.
fn redact_encoded_emails(input: &str) -> String {
    if !input.contains("%40") && !input.contains('@') {
        return input.to_owned();
    }
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut copied = 0;
    let mut from = 0;
    while let Some(offset) = bytes[from..]
        .iter()
        .position(|byte| *byte == b'@' || *byte == b'%')
    {
        let at = from + offset;
        from = at + 1;
        if at < copied {
            continue;
        }
        let encoded = bytes[at..].starts_with(b"%40");
        if bytes[at] == b'%' && !encoded {
            continue;
        }
        let mut local_start = at;
        while local_start > copied && is_address_char(bytes, local_start) {
            let encoded_unit = local_start >= 3
                && bytes[local_start - 3] == b'%'
                && bytes[local_start - 2].is_ascii_hexdigit()
                && bytes[local_start - 1].is_ascii_hexdigit();
            // A `%25` directly before the delimiter decodes to a trailing `%`,
            // which the corpus treats as the end of the local part.
            if encoded_unit
                && local_start == at
                && hex_byte(bytes[local_start - 2], bytes[local_start - 1]) == b'%'
            {
                break;
            }
            local_start -= if encoded_unit { 3 } else { 1 };
        }
        let domain_start = at + if encoded { 3 } else { 1 };
        if let Some(domain_end) = encoded_domain_end(bytes, domain_start)
            && (encoded || local_start < at || input[domain_start..domain_end].contains('%'))
        {
            out.push_str(&input[copied..local_start]);
            out.push_str("[REDACTED:email]");
            copied = domain_end;
            from = domain_end;
        }
    }
    out.push_str(&input[copied..]);
    out
}

/// The character ending at `at` (a `%XX` escape or one raw byte) decoded to an
/// address character.
fn is_address_char(bytes: &[u8], at: usize) -> bool {
    if at == 0 {
        return false;
    }
    let decoded = if at >= 3
        && bytes[at - 3] == b'%'
        && bytes[at - 2].is_ascii_hexdigit()
        && bytes[at - 1].is_ascii_hexdigit()
    {
        hex_byte(bytes[at - 2], bytes[at - 1])
    } else {
        bytes[at - 1]
    };
    decoded.is_ascii_alphanumeric() || matches!(decoded, b'.' | b'_' | b'%' | b'+' | b'-')
}

/// A domain is labels separated by a raw or encoded dot, containing one dot and
/// ending in a label of two or more letters. Returns the byte past that label.
fn encoded_domain_end(bytes: &[u8], from: usize) -> Option<usize> {
    let mut index = from;
    let mut label = 0usize;
    let mut dot = false;
    let mut letters = true;
    let mut end = None;
    while index < bytes.len() {
        let (decoded, step) = if bytes[index] == b'%'
            && index + 2 < bytes.len()
            && bytes[index + 1].is_ascii_hexdigit()
            && bytes[index + 2].is_ascii_hexdigit()
        {
            (hex_byte(bytes[index + 1], bytes[index + 2]), 3)
        } else {
            (bytes[index], 1)
        };
        if decoded.is_ascii_alphanumeric() || decoded == b'-' {
            if label == 0 {
                letters = true;
            }
            label += 1;
            letters &= decoded.is_ascii_alphabetic();
            index += step;
            if dot && label >= 2 && letters {
                end = Some(index);
            }
            continue;
        }
        if decoded == b'.' {
            if label > 0 {
                dot = true;
            }
            label = 0;
            index += step;
            continue;
        }
        break;
    }
    end
}

fn hex_byte(hi: u8, lo: u8) -> u8 {
    fn value(byte: u8) -> u8 {
        match byte {
            b'0'..=b'9' => byte - b'0',
            b'a'..=b'f' => byte - b'a' + 10,
            b'A'..=b'F' => byte - b'A' + 10,
            _ => 0,
        }
    }
    value(hi) * 16 + value(lo)
}

/// Removes `user[:password]@` from the authority. This works on the text rather
/// than the parsed URL: `Url` refuses to clear userinfo from a URL with no host,
/// such as `foo://u:p@/x`, and that would leave the credential in place.
///
/// A `//` opens an authority at the start of the input, or directly after a
/// scheme (`scheme:`), so an absolute URL embedded in text is covered. A scheme
/// that is itself a path segment (`/p://y`) does not count: that `//` is path
/// data. The authority ends at `/`, `?` or whitespace. A header value scans the
/// whole value and also ends at `#` or a quote, so a password containing `&` is
/// covered and a later field is not read as userinfo. A JSON value ends at an
/// unescaped quote for the same reason.
fn userinfo_edits(input: &str, header: bool, json: bool) -> Vec<Edit> {
    let mut edits = Vec::new();
    let mut from = 0;
    while let Some(found) = input[from..].find("//") {
        let slashes = from + found;
        let after_slashes = slashes + 2;
        if !opens_authority(input, slashes) {
            from = after_slashes;
            continue;
        }
        let authority_end = find_authority_end(input, after_slashes, header, json);
        let authority = &input[after_slashes..authority_end];
        if let Some(at) = authority.rfind('@') {
            edits.push(Edit {
                start: after_slashes,
                end: after_slashes + at + 1,
                oauth: false,
            });
        }
        from = authority_end;
    }
    edits
}

/// One replacement of `input[start..end]`: the span is deleted, or replaced
/// with `[REDACTED:oauth]` when `oauth` is set.
#[derive(Clone, Copy)]
struct Edit {
    start: usize,
    end: usize,
    oauth: bool,
}

/// Applies the edits in start order, whatever order the scanners produced.
/// Deletions remove userinfo; OAuth edits hide the value behind the token.
/// Where an OAuth edit overlaps a deletion the token covers the whole union,
/// so an OAuth-looking key inside a URL password cannot hide the userinfo
/// from the strip and a password containing `&key=` cannot survive as
/// authority text.
fn apply_edits(input: &str, edits: &mut [Edit]) -> String {
    edits.sort_by_key(|edit| edit.start);
    let mut out = String::with_capacity(input.len());
    let mut copied = 0;
    for edit in edits.iter() {
        if edit.end <= copied {
            continue;
        }
        if edit.start > copied {
            out.push_str(&input[copied..edit.start]);
        }
        if edit.oauth {
            out.push_str("[REDACTED:oauth]");
        }
        copied = edit.end;
    }
    out.push_str(&input[copied..]);
    out
}

/// The authority ends at `/`, `?` or whitespace. A header value also ends at
/// `#` or `"`; a JSON value at an unescaped `"`. `&` is not a bound: a password
/// may contain one.
fn find_authority_end(prefix: &str, start: usize, header: bool, json: bool) -> usize {
    let mut from = start;
    loop {
        let Some(found) = prefix[from..].find(|c: char| {
            c == '/'
                || c == '?'
                || c.is_whitespace()
                || ((header || json) && c == '"')
                || (header && c == '#')
        }) else {
            return prefix.len();
        };
        let at = from + found;
        if json && prefix[at..].starts_with('"') && escaped(prefix, at) {
            from = at + 1;
            continue;
        }
        return at;
    }
}

/// True when the byte at `at` is escaped by an odd run of backslashes.
fn escaped(input: &str, at: usize) -> bool {
    let bytes = input.as_bytes();
    let mut slashes = 0;
    while at > slashes && bytes[at - slashes - 1] == b'\\' {
        slashes += 1;
    }
    slashes % 2 == 1
}

/// The end of a JSON object field that follows a comma at `rest`, or zero.
/// Used only while scanning a recognized JSON value: a raw URL value runs to
/// `&` or `#`, so a comma and an object inside it stay covered.
fn json_gap(rest: &str) -> usize {
    let bytes = rest.as_bytes();
    if bytes.first() != Some(&b',') {
        return 0;
    }
    let mut i = 1;
    while i < bytes.len() && matches!(bytes[i], b' ' | b'\t' | b'\n' | b'\r') {
        i += 1;
    }
    if bytes.get(i) != Some(&b'{') {
        return 0;
    }
    i += 1;
    while i < bytes.len() && matches!(bytes[i], b' ' | b'\t' | b'\n' | b'\r') {
        i += 1;
    }
    if bytes.get(i) != Some(&b'"') {
        return 0;
    }
    i += 1;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i += 2,
            b'"' => break,
            _ => i += 1,
        }
    }
    if i >= bytes.len() {
        return 0;
    }
    let key_end = i + 1;
    i = key_end;
    while i < bytes.len() && matches!(bytes[i], b' ' | b'\t' | b'\n' | b'\r') {
        i += 1;
    }
    if bytes.get(i) == Some(&b':') {
        key_end
    } else {
        0
    }
}

/// A complete JSON value. Only those are bounded at a quote, so a quote inside
/// a raw URL stays.
fn is_json(input: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(input).is_ok()
}

fn opens_authority(prefix: &str, slashes: usize) -> bool {
    if slashes == 0 {
        return true;
    }
    let Some(before_colon) = prefix[..slashes].strip_suffix(':') else {
        return false;
    };
    let before_scheme = before_colon.trim_end_matches(is_scheme_char);
    let scheme = &before_colon[before_scheme.len()..];
    !scheme.is_empty() && !before_scheme.ends_with('/')
}

/// Characters an RFC 3986 scheme may contain after its first letter.
fn is_scheme_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.')
}

/// A key may start the input, follow `?`, `&` or `#`, or in `text` mode
/// follow whitespace, so a hash route such as `#/cb?code=…`, a parameter
/// nested inside another value (`next=/cb?code=…`) and a form-encoded body
/// are all covered. An OAuth value runs to the next `&` or `#`, including
/// spaces, raw quotes and a following object, so a non-JSON URL cannot leave
/// part of the value exposed. In `text` mode it also ends at whitespace, so
/// the rest of a message survives, and at a JSON object field (`{"key":`), so
/// a later field is not consumed. Inside a JSON value an unescaped `"` also
/// ends it, so the field name survives.
fn oauth_edits(input: &str, text: bool, json: bool) -> Vec<Edit> {
    let mut edits = Vec::new();
    let mut copied = 0;
    oauth_span_at(input, 0, text, json, &mut edits, &mut copied);
    for (i, c) in input.char_indices() {
        if i < copied || !(matches!(c, '?' | '&' | '#') || (text && c.is_whitespace())) {
            continue;
        }
        oauth_span_at(input, i + c.len_utf8(), text, json, &mut edits, &mut copied);
    }
    edits
}

/// Pushes one `key=value` span starting at `key_start` when the key names an
/// OAuth parameter. `copied` advances past the value, so the caller's scan
/// skips it.
fn oauth_span_at(
    input: &str,
    key_start: usize,
    text: bool,
    json: bool,
    edits: &mut Vec<Edit>,
    copied: &mut usize,
) {
    if key_start < *copied || key_start >= input.len() {
        return;
    }
    let rest = &input[key_start..];
    let Some(key_len) =
        rest.find(|c: char| matches!(c, '=' | '?' | '&' | '#') || c.is_whitespace())
    else {
        return;
    };
    if !rest[key_len..].starts_with('=') || !is_oauth_param(&rest[..key_len]) {
        return;
    }
    let value_start = key_start + key_len + 1;
    let mut value_end = input.len();
    let rest = &input[value_start..];
    let mut off = 0;
    while off < rest.len() {
        let c = rest[off..].chars().next().unwrap_or('\0');
        if c == '&'
            || c == '#'
            || (text && c.is_whitespace())
            || (json && c == '"' && !escaped(input, value_start + off))
        {
            value_end = value_start + off;
            break;
        }
        if text || json {
            let gap = json_gap(&rest[off..]);
            if gap > 0 && rest.as_bytes().get(off + gap - 1) == Some(&b'"') {
                value_end = value_start + off;
                break;
            }
            off += gap.max(c.len_utf8()).max(1);
        } else {
            off += c.len_utf8().max(1);
        }
    }
    edits.push(Edit {
        start: value_start,
        end: value_end,
        oauth: true,
    });
    *copied = value_end;
}

/// A candidate that fails the Luhn check is returned unchanged: only
/// consecutive digit runs are redacted, and the digit rule decides those.
fn redact_if_card(candidate: &str) -> String {
    let digits: String = candidate.chars().filter(char::is_ascii_digit).collect();
    if luhn_valid(&digits) {
        "[REDACTED:card]".to_owned()
    } else {
        candidate.to_owned()
    }
}

fn luhn_valid(digits: &str) -> bool {
    if !(13..=19).contains(&digits.len()) {
        return false;
    }
    let sum: u32 = digits
        .bytes()
        .rev()
        .enumerate()
        .map(|(i, b)| {
            let d = u32::from(b - b'0');
            if i % 2 == 1 {
                let doubled = d * 2;
                if doubled > 9 { doubled - 9 } else { doubled }
            } else {
                d
            }
        })
        .sum();
    sum.is_multiple_of(10)
}

/// Matches the decoded name, so `co%64e` is redacted as `code` is.
fn is_oauth_param(raw_key: &str) -> bool {
    form_urlencoded::parse(raw_key.as_bytes())
        .next()
        .is_some_and(|(key, _)| OAUTH_PARAMS.contains(&&*key))
}

/// Header names whose values are always replaced. The floor is not a
/// configuration: a project setting cannot put one of these back.
const DENIED_HEADERS: &[&str] = &[
    "authorization",
    "cookie",
    "set-cookie",
    "proxy-authorization",
    "x-api-key",
];

static HEADER_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)token|secret|session").expect("header denylist pattern"));

/// Whether `name` is on the header denylist floor: an exact denied name, or
/// any name containing `token`, `secret` or `session`. Matching is
/// case-insensitive.
pub fn header_denied(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    DENIED_HEADERS.contains(&lower.as_str()) || HEADER_PATTERN.is_match(&lower)
}

/// Replaces the value of every denied header with `[REDACTED:header]`. Every
/// other value masks its JSON credential fields first, then each OAuth value,
/// which ends at an unescaped quote so a later JSON field survives. The
/// userinfo of every URL in the value is removed next, the authority ending at
/// `/`, whitespace, `?`, `#` or a quote, so a password that itself contains `&`
/// is covered. The name is kept, so a reader can see that the header was
/// present.
pub fn redact_headers(headers: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    headers
        .iter()
        .map(|(name, value)| {
            let value = if header_denied(name) {
                "[REDACTED:header]".to_owned()
            } else {
                redact_header_value(value)
            };
            (name.clone(), value)
        })
        .collect()
}

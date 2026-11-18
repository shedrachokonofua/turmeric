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

// `%40` is an encoded `@`, which EMAIL cannot match, and urlencoded form
// bodies reach ingest as their encoded text. The local part takes only escapes
// that decode to an address character, so an encoded delimiter such as `%2F`
// stays as written and the body's structure is unchanged.
static ENCODED_EMAIL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?:[A-Za-z0-9._+-]|%[0-9A-Fa-f]{2})+%40[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
        .expect("encoded email")
});

static JWT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"eyJ[A-Za-z0-9_-]*\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+").expect("jwt")
});

// ASCII digits and an ASCII word boundary, matching the TS reference: a card
// after a non-ASCII letter still redacts (`é4539 …`). Long digit runs are
// Unicode decimal digits in both languages (`\d` here, `\p{Nd}` in TS).
static CARD: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?-u:\b)[0-9](?:[ \t-]*[0-9]){12,18}(?-u:\b)").expect("card"));

static DIGITS: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\d{9,}").expect("digits"));
// Match complete JSON string fields without parsing or reserializing the body.
// Decoding the key also covers escaped names such as access_\u0074oken.
static JSON_FIELD: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"("(?:[^"\\]|\\.)*")(\s*:\s*)"(?:[^"\\]|\\.)*""#).expect("JSON field")
});

fn redact_json_oauth(input: &str) -> std::borrow::Cow<'_, str> {
    JSON_FIELD.replace_all(input, |caps: &Captures| {
        let denied = serde_json::from_str::<String>(&caps[1])
            .is_ok_and(|key| OAUTH_PARAMS.contains(&key.as_str()));
        if denied {
            format!("{}{}\"[REDACTED:oauth]\"", &caps[1], &caps[2])
        } else {
            caps[0].to_owned()
        }
    })
}

/// Replaces emails, JWTs, OAuth parameter values, Luhn-valid card numbers and
/// digit runs of nine or more in `input`. OAuth runs first so a secret is
/// replaced before the token rules see its parts, and the percent-encoded
/// email pass runs after the plain one, as in the TS reference.
pub fn redact_text(input: &str) -> String {
    let oauth = redact_oauth_params(&redact_json_oauth(input), true, false);
    let emails = EMAIL.replace_all(&oauth, "[REDACTED:email]");
    apply_text_rules(&redact_encoded_emails(&emails))
}

/// JWTs, Luhn-valid card numbers and digit runs, in that order, so a card
/// number is not partially consumed by the digit rule.
fn apply_text_rules(input: &str) -> String {
    let text = JWT.replace_all(input, "[REDACTED:jwt]");
    let text = CARD.replace_all(&text, |caps: &Captures| redact_if_card(&caps[0]));
    DIGITS.replace_all(&text, "[REDACTED:digits]").into_owned()
}

fn redact_encoded_emails(input: &str) -> std::borrow::Cow<'_, str> {
    ENCODED_EMAIL.replace_all(input, |caps: &Captures| {
        let candidate = &caps[0];
        let at = candidate.rfind("%40").expect("encoded email contains %40");
        let local = &candidate[..at];
        let mut start = local.len();
        while start > 0 {
            let (token, width) = if start >= 3 && local.as_bytes()[start - 3] == b'%' {
                (&local[start - 3..start], 3)
            } else {
                (&local[start - 1..start], 1)
            };
            if !is_address_token(token) {
                break;
            }
            start -= width;
        }
        format!("{}[REDACTED:email]", &local[..start])
    })
}

fn is_address_token(token: &str) -> bool {
    let decoded = if token.len() == 3 && token.starts_with('%') {
        u8::from_str_radix(&token[1..], 16).ok().map(char::from)
    } else {
        token.chars().next()
    };
    decoded.is_some_and(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '+' | '-'))
}

/// Strips userinfo, replaces the value of each OAuth parameter in the query and
/// fragment, then applies [`redact_text`]. The OAuth pass works on the text, not
/// the parsed URL, so it holds for inputs `Url::parse` rejects. It runs before the
/// text pass, which can rewrite the authority into something unparseable.
pub fn redact_url(input: &str) -> String {
    let without_userinfo = strip_userinfo(input, false);
    let oauth = redact_oauth_params(&without_userinfo, false, false);
    redact_text(&oauth)
}

/// Removes `user[:password]@` from the authority. This works on the text rather
/// than the parsed URL: `Url` refuses to clear userinfo from a URL with no host,
/// such as `foo://u:p@/x`, and that would leave the credential in place.
fn strip_userinfo(input: &str, header: bool) -> String {
    apply_edits(input, &userinfo_edits(input, header))
}

/// A `//` opens an authority at the start of the input, or directly after a
/// scheme (`scheme:`), so an absolute URL embedded in text is covered. A scheme
/// that is itself a path segment (`/p://y`) does not count: that `//` is path
/// data. The authority ends at `/` or whitespace. For a header value the whole
/// value is scanned, so a later URL is covered too, and the authority also ends
/// at `?`, `#` or a quote, so the scan cannot read past a JSON or form-encoded
/// field and take its text for userinfo. Each edit removes `user[:password]@`
/// and keeps the host.
fn userinfo_edits(input: &str, header: bool) -> Vec<Edit> {
    let limit = if header {
        input.len()
    } else {
        input.find(['?', '#']).unwrap_or(input.len())
    };
    let prefix = &input[..limit];
    let mut edits = Vec::new();
    let mut from = 0;
    while let Some(found) = prefix[from..].find("//") {
        let slashes = from + found;
        let after_slashes = slashes + 2;
        if !opens_authority(prefix, slashes) {
            from = after_slashes;
            continue;
        }
        let authority_end = prefix[after_slashes..]
            .find(|c: char| {
                c == '/' || c.is_whitespace() || (header && matches!(c, '?' | '#' | '"'))
            })
            .map_or(prefix.len(), |n| after_slashes + n);
        let authority = &prefix[after_slashes..authority_end];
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

/// A `//` opens an authority at the start of the input, or directly after a
/// scheme (`scheme:`), so an absolute URL embedded in text is covered. A
/// scheme that is itself a path segment (`/p://y`) does not count.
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
/// are all covered. An OAuth value runs to the next `&` or `#`; in `text`
/// mode it also ends at whitespace, so the rest of a message survives. In
/// `quote` mode it ends at an unescaped `"`, so a JSON field's closing quote
/// bounds it and a later field is not consumed.
fn redact_oauth_params(input: &str, text: bool, quote: bool) -> String {
    apply_edits(input, &oauth_value_edits(input, text, quote))
}

/// The value span of every OAuth parameter, in order. `copied` skips the spans
/// already found, so a key inside a replaced value is not rescanned.
fn oauth_value_edits(input: &str, text: bool, quote: bool) -> Vec<Edit> {
    let mut edits = Vec::new();
    let mut copied = 0;
    if let Some((start, end)) = oauth_value_span(input, 0, text, quote) {
        edits.push(Edit {
            start,
            end,
            oauth: true,
        });
        copied = end;
    }
    for (i, c) in input.char_indices() {
        if i < copied || !(matches!(c, '?' | '&' | '#') || (text && c.is_whitespace())) {
            continue;
        }
        if let Some((start, end)) = oauth_value_span(input, i + c.len_utf8(), text, quote) {
            edits.push(Edit {
                start,
                end,
                oauth: true,
            });
            copied = end;
        }
    }
    edits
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

/// A value whose own delimiters match and whose first element is a JSON value.
/// Only those end an OAuth value at a quote, so a quote inside a raw URL stays.
fn is_json(input: &str) -> bool {
    let value = input.trim();
    let mut chars = value.chars();
    let (Some(open), Some(close)) = (chars.next(), value.chars().next_back()) else {
        return false;
    };
    let rest = value[open.len_utf8()..].trim_start();
    let next = rest.chars().next();
    match (open, close, next) {
        ('{', '}', Some('"') | Some('}')) => true,
        ('[', ']', Some(next)) => "\"{}[]tfn-0123456789".contains(next),
        _ => false,
    }
}

/// One replacement of `input[start..end]`: the span is deleted, or replaced
/// with `[REDACTED:oauth]` when `oauth` is set.
struct Edit {
    start: usize,
    end: usize,
    oauth: bool,
}

/// Applies non-overlapping edits in order. Deletions remove userinfo; OAuth
/// edits hide the value behind the token.
fn apply_edits(input: &str, edits: &[Edit]) -> String {
    let mut out = String::with_capacity(input.len());
    let mut copied = 0;
    for edit in edits {
        out.push_str(&input[copied..edit.start]);
        if edit.oauth {
            out.push_str("[REDACTED:oauth]");
        }
        copied = edit.end;
    }
    out.push_str(&input[copied..]);
    out
}

/// The value span of the `key=value` starting at `key_start` when the key
/// names an OAuth parameter.
fn oauth_value_span(
    input: &str,
    key_start: usize,
    text: bool,
    quote: bool,
) -> Option<(usize, usize)> {
    if key_start >= input.len() {
        return None;
    }
    let rest = &input[key_start..];
    let key_len = rest.find(|c: char| matches!(c, '=' | '?' | '&' | '#') || c.is_whitespace())?;
    if !rest[key_len..].starts_with('=') || !is_oauth_param(&rest[..key_len]) {
        return None;
    }
    let value_start = key_start + key_len + 1;
    let mut value_end = input.len();
    for (off, c) in input[value_start..].char_indices() {
        if c == '&'
            || c == '#'
            || (text && c.is_whitespace())
            || (quote && c == '"' && !escaped(input, value_start + off))
        {
            value_end = value_start + off;
            break;
        }
    }
    Some((value_start, value_end))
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

/// Replaces the value of every denied header with `[REDACTED:header]`.
///
/// Every other value masks its JSON credential fields first, then applies the
/// userinfo and OAuth scans as one conservative union over that same masked
/// value, so neither scan can delete the `@` or the `&key=` the other needs.
/// The value then takes the URL floor's text rules, including the
/// percent-encoded email pass, so a header is redacted like the same string in
/// a URL or body. A JSON value skips the text floor's OAuth rescan only: that
/// scan has no quote bound and would consume the rest of the value. The name is
/// kept, so a reader can see that the header was present.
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

fn redact_header_value(value: &str) -> String {
    let masked = redact_json_oauth(value);
    let unioned = apply_edits(&masked, &header_edits(&masked));
    if is_json(&unioned) {
        let encoded = redact_encoded_emails(&unioned);
        apply_text_rules(&EMAIL.replace_all(&encoded, "[REDACTED:email]"))
    } else {
        redact_text(&unioned)
    }
}

/// The header floor's edits: the userinfo and OAuth scans both read the same
/// masked value, and their spans are merged. Where they overlap the whole span
/// becomes the OAuth token, so an OAuth-looking key inside a URL password
/// cannot hide the userinfo from the strip (`https://alice:SECRET&code=OTHER@`
/// `localhost/` keeps no fragment of the password) and a password that itself
/// contains `&key=` cannot survive as authority text. Ambiguous text is
/// over-redacted rather than leaked.
fn header_edits(masked: &str) -> Vec<Edit> {
    let mut edits = userinfo_edits(masked, true);
    edits.extend(oauth_value_edits(masked, false, true));
    edits.sort_by_key(|edit| edit.start);
    let mut merged: Vec<Edit> = Vec::with_capacity(edits.len());
    for edit in edits {
        match merged.last_mut() {
            Some(last) if edit.start <= last.end => {
                last.end = last.end.max(edit.end);
                last.oauth |= edit.oauth;
            }
            _ => merged.push(edit),
        }
    }
    merged
}

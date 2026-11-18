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

/// A form-encoded `@` (`%40`). Bodies and query strings carry contacts this
/// way, and the literal `@` rule above cannot match them.
static EMAIL_ENCODED: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"[A-Za-z0-9._%+-]+%40[A-Za-z0-9.-]+\.[A-Za-z]{2,}").expect("encoded email")
});

static JWT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"eyJ[A-Za-z0-9_-]*\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+").expect("jwt")
});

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

/// Replaces emails (literal or `%40`), JWTs, OAuth parameter values,
/// Luhn-valid card numbers and digit runs of nine or more in `input`. OAuth
/// runs first so a secret is replaced before the token rules see its parts.
/// The rules after it run in that order, so a card number is not partially
/// consumed by the digit rule.
pub fn redact_text(input: &str) -> String {
    let json = redact_json_oauth(input);
    let text = redact_oauth_params(&json, true);
    let text = EMAIL.replace_all(&text, "[REDACTED:email]");
    let text = EMAIL_ENCODED.replace_all(&text, "[REDACTED:email]");
    let text = JWT.replace_all(&text, "[REDACTED:jwt]");
    let text = redact_cards(&text);
    DIGITS.replace_all(&text, "[REDACTED:digits]").into_owned()
}

/// Strips userinfo, replaces the value of each OAuth parameter in the query and
/// fragment, then applies [`redact_text`]. The OAuth pass works on the text, not
/// the parsed URL, so it holds for inputs `Url::parse` rejects. It runs before the
/// text pass, which can rewrite the authority into something unparseable.
pub fn redact_url(input: &str) -> String {
    let without_userinfo = strip_userinfo(input);
    let oauth = redact_oauth_params(&without_userinfo, false);
    redact_text(&oauth)
}

/// Removes `user[:password]@` from the authority. This works on the text rather
/// than the parsed URL: `Url` refuses to clear userinfo from a URL with no host,
/// such as `foo://u:p@/x`, and that would leave the credential in place.
///
/// A `//` opens an authority at the start of the input, or directly after a
/// scheme (`scheme:`), so an absolute URL embedded in text is covered. A scheme
/// that is itself a path segment (`/p://y`) does not count: that `//` is path
/// data. The authority ends at `/` or whitespace.
fn strip_userinfo(input: &str) -> String {
    let limit = input.find(['?', '#']).unwrap_or(input.len());
    let (prefix, tail) = input.split_at(limit);
    let mut out = String::with_capacity(input.len());
    let mut copied = 0;
    let mut from = 0;
    while let Some(found) = prefix[from..].find("//") {
        let slashes = from + found;
        let after_slashes = slashes + 2;
        if !opens_authority(prefix, slashes) {
            from = after_slashes;
            continue;
        }
        let authority_end = prefix[after_slashes..]
            .find(|c: char| c == '/' || c.is_whitespace())
            .map_or(prefix.len(), |n| after_slashes + n);
        let authority = &prefix[after_slashes..authority_end];
        if let Some(at) = authority.rfind('@') {
            out.push_str(&prefix[copied..after_slashes]);
            out.push_str(&authority[at + 1..]);
            copied = authority_end;
        }
        from = authority_end;
    }
    out.push_str(&prefix[copied..]);
    out.push_str(tail);
    out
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
/// are all covered. An OAuth value runs to the next `&` or `#`; in `text`
/// mode it also ends at whitespace, so the rest of a message survives.
fn redact_oauth_params(input: &str, text: bool) -> String {
    let mut out = String::with_capacity(input.len());
    let mut copied = 0;
    redact_key_at(input, 0, text, &mut out, &mut copied);
    for (i, c) in input.char_indices() {
        if i < copied || !(matches!(c, '?' | '&' | '#') || (text && c.is_whitespace())) {
            continue;
        }
        redact_key_at(input, i + c.len_utf8(), text, &mut out, &mut copied);
    }
    out.push_str(&input[copied..]);
    out
}

/// Replaces one `key=value` starting at `key_start` when the key names an
/// OAuth parameter. `copied` advances past the replaced value, so the caller's
/// scan skips it.
fn redact_key_at(input: &str, key_start: usize, text: bool, out: &mut String, copied: &mut usize) {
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
    let value_end = input[value_start..]
        .find(|c: char| c == '&' || c == '#' || (text && c.is_whitespace()))
        .map_or(input.len(), |n| value_start + n);
    out.push_str(&input[*copied..value_start]);
    out.push_str("[REDACTED:oauth]");
    *copied = value_end;
}

/// A card number may sit beside another digit group (an expiry, a CVV, a
/// leading group, a second card) with a space, tab, hyphen, `+` or `%20`
/// between them. Walk the text once, split it where anything else appears,
/// and collect every Luhn-valid 13-19 digit window of whole runs. Adjacent
/// windows that overlap are one number split by an earlier false prefix, so
/// merge them and redact the union. `%20` is a separator, so its `2` and `0`
/// are not digits. A group with no valid window is unchanged, and the digit
/// rule still decides a consecutive run over 19 digits.
fn redact_cards(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut copied = 0;
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index..].starts_with(b"%20") {
            index += 3;
            continue;
        }
        if !bytes[index].is_ascii_digit() {
            index += 1;
            continue;
        }
        let mut runs: Vec<(usize, usize)> = Vec::new();
        let mut cursor = index;
        loop {
            if cursor >= bytes.len() || !bytes[cursor].is_ascii_digit() {
                break;
            }
            let start = cursor;
            while cursor < bytes.len() && bytes[cursor].is_ascii_digit() {
                cursor += 1;
            }
            runs.push((start, cursor - start));
            let mut separated = false;
            while cursor < bytes.len() {
                if bytes[cursor..].starts_with(b"%20") {
                    cursor += 3;
                    separated = true;
                } else if matches!(bytes[cursor], b' ' | b'\t' | b'+' | b'-') {
                    cursor += 1;
                    separated = true;
                } else {
                    break;
                }
            }
            if !separated {
                break;
            }
        }
        let mut windows: Vec<(usize, usize)> = Vec::new();
        let mut first = 0;
        while first < runs.len() {
            let mut value = String::new();
            let mut ends: Vec<(usize, usize)> = Vec::new();
            for run in &runs[first..] {
                if value.len() + run.1 > 19 {
                    break;
                }
                value.push_str(&text[run.0..run.0 + run.1]);
                if value.len() >= 13 {
                    ends.push((run.0 + run.1, value.len()));
                }
            }
            for &(end, length) in &ends {
                if luhn_valid(&value[..length]) {
                    windows.push((runs[first].0, end));
                }
            }
            first += 1;
        }
        for (begin, end) in merge_windows(windows) {
            out.push_str(&text[copied..begin]);
            out.push_str("[REDACTED:card]");
            copied = end;
        }
        index = cursor;
    }
    out.push_str(&text[copied..]);
    out
}

/// Windows arrive sorted by start. A later window that starts before the
/// previous one ends shares digits with it: one card was found twice, or a
/// false prefix window overlaps the real number, so the union is the safe
/// replacement.
fn merge_windows(windows: Vec<(usize, usize)>) -> Vec<(usize, usize)> {
    let mut merged: Vec<(usize, usize)> = Vec::with_capacity(windows.len());
    for (begin, end) in windows {
        match merged.last_mut() {
            Some(last) if begin < last.1 => last.1 = last.1.max(end),
            _ => merged.push((begin, end)),
        }
    }
    merged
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

/// Replaces the value of every denied header with `[REDACTED:header]`. A
/// header that is not denied is left as sent. The name is kept, so a reader
/// can see that the header was present.
pub fn redact_headers(headers: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    headers
        .iter()
        .map(|(name, value)| {
            let value = if header_denied(name) {
                "[REDACTED:header]".to_owned()
            } else {
                value.clone()
            };
            (name.clone(), value)
        })
        .collect()
}

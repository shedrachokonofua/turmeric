//! Redaction floor applied to text and URLs before they are stored. Each rule
//! replaces its match with a stable `[REDACTED:<kind>]` token. Every rule's
//! output is one of those tokens, which no rule matches, so both functions are
//! idempotent: `f(f(x)) == f(x)`.

use std::sync::LazyLock;

use regex::{Captures, Regex};
use url::Url;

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

static CARD: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b\d(?:[ -]?\d){12,18}\b").expect("card"));

static DIGITS: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\d{9,}").expect("digits"));

/// Replaces emails, JWTs, Luhn-valid card numbers and digit runs of nine or
/// more in `input`. The rules run in that order, so a card number is not
/// partially consumed by the digit rule.
pub fn redact_text(input: &str) -> String {
    let text = EMAIL.replace_all(input, "[REDACTED:email]");
    let text = JWT.replace_all(&text, "[REDACTED:jwt]");
    let text = CARD.replace_all(&text, |caps: &Captures| redact_if_card(&caps[0]));
    DIGITS.replace_all(&text, "[REDACTED:digits]").into_owned()
}

/// Applies [`redact_text`] to the URL's string form, then replaces the value of
/// each OAuth parameter in the query and fragment. An input that does not parse
/// as a URL falls back to text redaction alone.
pub fn redact_url(input: &str) -> String {
    let text = redact_text(input);
    let Ok(mut url) = Url::parse(&text) else {
        return text;
    };
    let query = url.query().map(redact_pairs);
    url.set_query(query.as_deref());
    if let Some(fragment) = url.fragment().map(redact_pairs) {
        url.set_fragment(Some(&fragment));
    }
    url.to_string()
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

fn redact_pairs(pairs: &str) -> String {
    pairs
        .split('&')
        .map(|pair| match pair.split_once('=') {
            Some((key, _)) if OAUTH_PARAMS.contains(&key) => format!("{key}=[REDACTED:oauth]"),
            _ => pair.to_owned(),
        })
        .collect::<Vec<_>>()
        .join("&")
}

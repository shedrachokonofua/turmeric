//! Redaction floor applied to text and URLs before they are stored. Each rule
//! replaces its match with a stable `[REDACTED:<kind>]` token. Every rule's
//! output is one of those tokens, which no rule matches, so both functions are
//! idempotent: `f(f(x)) == f(x)`.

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

static CARD: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b\d(?:[ \t-]*\d){12,18}\b").expect("card"));

static DIGITS: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\d{9,}").expect("digits"));

static OAUTH_PAIR: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"([?&#])([^=&#?]+)=[^&#]*").expect("oauth pair"));

/// Replaces emails, JWTs, Luhn-valid card numbers and digit runs of nine or
/// more in `input`. The rules run in that order, so a card number is not
/// partially consumed by the digit rule.
pub fn redact_text(input: &str) -> String {
    let text = EMAIL.replace_all(input, "[REDACTED:email]");
    let text = JWT.replace_all(&text, "[REDACTED:jwt]");
    let text = CARD.replace_all(&text, |caps: &Captures| redact_if_card(&caps[0]));
    DIGITS.replace_all(&text, "[REDACTED:digits]").into_owned()
}

/// Strips userinfo, replaces the value of each OAuth parameter in the query and
/// fragment, then applies [`redact_text`]. The OAuth pass works on the text, not
/// the parsed URL, so it holds for inputs `Url::parse` rejects. It runs before the
/// text pass, which can rewrite the authority into something unparseable.
pub fn redact_url(input: &str) -> String {
    let without_userinfo = strip_userinfo(input);
    let oauth = redact_oauth_params(&without_userinfo);
    redact_text(&oauth)
}

/// Removes `user[:password]@` from the authority. This works on the text rather
/// than the parsed URL: `Url` refuses to clear userinfo from a URL with no host,
/// such as `foo://u:p@/x`, and that would leave the credential in place.
fn strip_userinfo(input: &str) -> String {
    let prefix_end = input.find(['?', '#']).unwrap_or(input.len());
    let (prefix, tail) = input.split_at(prefix_end);
    let Some(slashes) = prefix.find("//") else {
        return input.to_owned();
    };
    let (head, rest) = prefix.split_at(slashes + 2);
    let authority_end = rest.find('/').unwrap_or(rest.len());
    let (authority, path) = rest.split_at(authority_end);
    match authority.rfind('@') {
        Some(at) => format!("{head}{}{path}{tail}", &authority[at + 1..]),
        None => input.to_owned(),
    }
}

/// A key may follow `?`, `&` or `#`, so a hash route such as `#/cb?code=…`
/// is covered, as are query and fragment pairs.
fn redact_oauth_params(input: &str) -> String {
    OAUTH_PAIR
        .replace_all(input, |caps: &Captures| {
            if is_oauth_param(&caps[2]) {
                format!("{}{}=[REDACTED:oauth]", &caps[1], &caps[2])
            } else {
                caps[0].to_owned()
            }
        })
        .into_owned()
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

//! Bot taxonomy (spec §7, §11).
//!
//! One event is automated when any stored input says so:
//!
//! - `$bot` is the boolean flag ingest writes for a new row.
//! - `$device_type` is `bot`, which ingest already writes when woothee
//!   classifies the User-Agent as a crawler.
//! - `$raw_user_agent` matches a known crawler or headless signature. Ingest
//!   stores the raw agent only for a row this taxonomy classifies, so a human
//!   agent is not persisted. Query time still matches the property when an
//!   older row has it.
//!
//! Rows ingested before `$bot` existed have neither flag. Their `$device_type`
//! still marks woothee crawlers, and a stored `$raw_user_agent` is matched
//! here, so those rows classify at query time without a backfill. A client
//! cannot set `$bot`: ingest overwrites it.
//!
//! The SDK's `$lib` names the capture library, not automation, and is not a
//! taxonomy input.

/// Event property ingest sets to `true` or `false` for every new row.
pub const BOT_PROPERTY: &str = "$bot";

/// Event property ingest already sets to `bot` for a woothee crawler.
pub const DEVICE_TYPE_PROPERTY: &str = "$device_type";

/// The device-type value that marks a woothee crawler.
pub const DEVICE_TYPE_BOT: &str = "bot";

/// Raw User-Agent, stored only when this taxonomy classifies the row.
pub const RAW_USER_AGENT_PROPERTY: &str = "$raw_user_agent";

/// Substrings of a User-Agent that identify a crawler or headless client.
///
/// Case-insensitive. The list is closed: woothee already covers the common
/// crawler category, and these names are the headless and automation clients
/// it reports as an ordinary browser, plus crawler tokens it misses.
pub const SIGNATURES: &[&str] = &[
    "HeadlessChrome",
    "PhantomJS",
    "SlimerJS",
    "Selenium",
    "Puppeteer",
    "Playwright",
    "WebDriver",
    "Chrome-Lighthouse",
    "BingPreview",
    "Google-Read-Aloud",
    "Googlebot",
    "Bingbot",
    "DuckDuckBot",
    "Baiduspider",
    "YandexBot",
    "Applebot",
    "PetalBot",
    "AhrefsBot",
    "SemrushBot",
    "GPTBot",
    "ChatGPT-User",
    "ClaudeBot",
    "Claude-User",
    "PerplexityBot",
    "Bytespider",
    "Amazonbot",
    "facebookexternalhit",
    "Twitterbot",
    "Slackbot",
    "Discordbot",
    "LinkedInBot",
    "WhatsApp",
    "TelegramBot",
];

/// Whether `user_agent` is a known crawler or headless client.
///
/// `None` and an empty agent are human: absence is not evidence.
pub fn is_automated_user_agent(user_agent: Option<&str>) -> bool {
    let Some(agent) = user_agent else {
        return false;
    };
    if agent.is_empty() {
        return false;
    }
    SIGNATURES
        .iter()
        .any(|signature| contains_ignore_ascii_case(agent, signature))
}

/// The `$bot` value ingest persists for a request.
///
/// A woothee crawler (`device_type` of `bot`) and a signature match are both
/// automated. Anything else, including a missing agent, is not.
pub fn classify(user_agent: Option<&str>, device_type: Option<&str>) -> bool {
    device_type == Some(DEVICE_TYPE_BOT) || is_automated_user_agent(user_agent)
}

fn contains_ignore_ascii_case(haystack: &str, needle: &str) -> bool {
    haystack.len() >= needle.len()
        && haystack
            .as_bytes()
            .windows(needle.len())
            .any(|window| window.eq_ignore_ascii_case(needle.as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn taxonomy_classifies_crawlers_headless_clients_and_humans() {
        assert!(classify(None, Some(DEVICE_TYPE_BOT)));
        assert!(classify(
            Some("Mozilla/5.0 (compatible; Googlebot/2.1)"),
            None
        ));
        assert!(classify(
            Some("Mozilla/5.0 HeadlessChrome/120.0.0.0 Safari/537.36"),
            Some("desktop")
        ));
        assert!(classify(
            Some("Mozilla/5.0 (X11) AppleWebKit Chrome/120.0.0.0 Safari/537.36 Playwright"),
            None
        ));
        assert!(is_automated_user_agent(Some(
            "Mozilla/5.0 (compatible; claudebot/1.0)"
        )));
        assert!(!classify(None, None));
        assert!(!classify(Some(""), Some("desktop")));
        assert!(!classify(
            Some(
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
            ),
            Some("desktop")
        ));
    }
}

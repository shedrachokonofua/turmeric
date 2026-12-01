//! Bot taxonomy (spec §7, §11).
//!
//! Ingest owns every input here. It drops a client's `$bot`, `$device_type` and
//! `$raw_user_agent` before it classifies, then writes:
//!
//! - `$bot`: the boolean for every new row. It is true when the User-Agent
//!   matches [`SIGNATURES`] or woothee reports the crawler category.
//! - `$device_type`: the woothee category only. A crawler is `bot`.
//!
//! The User-Agent is not stored. It is client text, and no query reads it, so
//! persisting it would copy a credential or an arbitrary secret into every
//! event of the batch. A client `$raw_user_agent` is dropped.
//!
//! Query time reads `$bot` and `$device_type`, and nothing else. A row with
//! neither property is not automated.
//!
//! Rows ingested before `$bot` existed have no server flag and no stored
//! agent. Their `$device_type` still marks woothee crawlers, so they classify
//! without a backfill. A headless browser that woothee reported as desktop has
//! no remaining evidence, so it stays a human row. Ingest did not overwrite a
//! client `$bot` or `$device_type` before this change, so a pre-change row
//! cannot be told apart from a client's own mark; a client `$bot` counts like
//! a server verdict.
//!
//! The SDK's `$lib` names the capture library, not automation, and is not a
//! taxonomy input.

/// Event property ingest sets to `true` or `false` for every new row.
pub const BOT_PROPERTY: &str = "$bot";

/// Event property ingest already sets to `bot` for a woothee crawler.
pub const DEVICE_TYPE_PROPERTY: &str = "$device_type";

/// The device-type value that marks a woothee crawler.
pub const DEVICE_TYPE_BOT: &str = "bot";

/// The client property name ingest drops. The User-Agent is classified and
/// then discarded; it is never stored.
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

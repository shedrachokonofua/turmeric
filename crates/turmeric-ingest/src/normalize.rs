//! Turns a verified SDK batch into the [`IngestedBatch`] the worker consumes.
//! Everything that depends on the server clock or the token lives here, so the
//! pipeline in `handler` stays a sequence of steps and this module owns the rules.

use chrono::{DateTime, Duration, Utc};

/// Client clocks are corrected by `received_at - sent_at`. The result is the
/// batch's skew: positive when the client clock runs ahead of ingest.
pub fn batch_skew_ms(received_at: DateTime<Utc>, sent_at: DateTime<Utc>) -> i64 {
    (received_at - sent_at).num_milliseconds()
}

/// Shifts `client_ts` by the batch skew, then clamps to `received_at` so an
/// event can never be dated in the future. Returns `None` when the corrected
/// time falls before `received_at - horizon`: such an event would land in a
/// partition whose retention has already expired.
pub fn corrected_ts(
    client_ts: DateTime<Utc>,
    skew_ms: i64,
    received_at: DateTime<Utc>,
    horizon: Duration,
) -> Option<DateTime<Utc>> {
    let shifted = client_ts + Duration::milliseconds(skew_ms);
    let ts = shifted.min(received_at);
    (ts >= received_at - horizon).then_some(ts)
}

/// Lowercases an id and keeps it only when it is exactly `len` hex digits.
/// A malformed id is cleared rather than rejected, so one bad trace field
/// cannot drop an otherwise valid event.
pub fn normalize_hex_id(raw: &str, len: usize) -> String {
    let lowered = raw.to_ascii_lowercase();
    let well_formed = lowered.len() == len && lowered.bytes().all(|b| b.is_ascii_hexdigit());
    if well_formed { lowered } else { String::new() }
}

/// Trims an event name. Returns `None` when nothing is left, because an
/// unnamed event cannot be queried or counted.
pub fn normalize_event_name(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn at(ms: i64) -> DateTime<Utc> {
        Utc.timestamp_millis_opt(1_792_454_400_000 + ms).unwrap()
    }

    #[test]
    fn skew_is_received_minus_sent() {
        assert_eq!(batch_skew_ms(at(5_000), at(2_000)), 3_000);
        assert_eq!(batch_skew_ms(at(2_000), at(5_000)), -3_000);
    }

    #[test]
    fn corrected_ts_applies_the_skew() {
        let horizon = Duration::hours(25);
        let ts = corrected_ts(at(1_000), 3_000, at(10_000), horizon);
        assert_eq!(ts, Some(at(4_000)));
    }

    #[test]
    fn corrected_ts_never_passes_received_at() {
        let horizon = Duration::hours(25);
        let ts = corrected_ts(at(9_000), 5_000, at(10_000), horizon);
        assert_eq!(ts, Some(at(10_000)));
    }

    #[test]
    fn corrected_ts_older_than_the_horizon_is_dropped() {
        let horizon = Duration::hours(25);
        let received = at(0);
        let too_old = received - Duration::hours(26);
        assert_eq!(corrected_ts(too_old, 0, received, horizon), None);
    }

    #[test]
    fn corrected_ts_exactly_at_the_horizon_is_kept() {
        let horizon = Duration::hours(25);
        let received = at(0);
        let edge = received - horizon;
        assert_eq!(corrected_ts(edge, 0, received, horizon), Some(edge));
    }

    #[test]
    fn trace_id_is_lowercased_and_kept_at_32_hex() {
        let raw = "0AF7651916CD43DD8448EB211C80319C";
        assert_eq!(
            normalize_hex_id(raw, 32),
            "0af7651916cd43dd8448eb211c80319c"
        );
    }

    #[test]
    fn trace_id_of_the_wrong_length_is_cleared() {
        assert_eq!(normalize_hex_id("0af765", 32), "");
        assert_eq!(
            normalize_hex_id("0af7651916cd43dd8448eb211c80319c00", 32),
            ""
        );
    }

    #[test]
    fn span_id_is_checked_at_16_hex() {
        assert_eq!(normalize_hex_id("B7AD6B7169203331", 16), "b7ad6b7169203331");
        assert_eq!(normalize_hex_id("b7ad6b71692033zz", 16), "");
    }

    #[test]
    fn event_name_is_trimmed_and_empty_names_are_rejected() {
        assert_eq!(
            normalize_event_name("  page_view "),
            Some("page_view".into())
        );
        assert_eq!(normalize_event_name("   "), None);
        assert_eq!(normalize_event_name(""), None);
    }
}

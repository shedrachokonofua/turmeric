//! Opt-in actor sampling and its extrapolation.
//!
//! The sample is the guarded event leaf ([`crate::source::Source`]). This
//! module turns a request into one [`SamplingEstimate`], binds its
//! `kept_slots` for SQL, and owns the extrapolation arithmetic. Absence and
//! `factor = 1` are exact: no predicate, no parameter, no metadata, no scaling.
//!
//! An explicit factor in `(0, 1)` keeps every event of an actor whose
//! `cityHash64(project_id, actor) % 1_000_000` is below `kept_slots`, where
//! `kept_slots` is `round(factor × 1_000_000)` clamped to `1..=999_999`: the
//! predicate can neither keep no slot nor every slot. Rust computes
//! `kept_slots` once and binds it as `{sample_kept:UInt64}`. The predicate and
//! every SQL extrapolation read that bound value, so the actors kept and the
//! scale applied cannot disagree, and no SQL re-rounds the requested float.
//!
//! `actor` is the resolved identity: `dictGetOrDefault` returns `distinct_id`
//! until an identity merge, so an anonymous distinct id is its own actor and a
//! merged one follows every device that resolves to the same person. Events
//! with no distinct id share the empty identity, which every person-based count
//! already treats as one person, so the sample keeps or drops them together.
//! Group keys are not the sample unit: group aggregation and group breakdowns
//! have no store yet, and a group chart would otherwise split one actor's rows.
//!
//! Because the predicate drops whole actors, a kept actor's funnel steps,
//! retention returns and lifecycle transitions stay together. Independently
//! sampled event rows would not.
//!
//! Let `p = kept_slots / 1_000_000` be the effective factor. Each actor is kept
//! with probability `p` over the hash, so for an additive count `C = Σ c_a`
//! over actors, the estimate `C_S / p` has expectation `C` over the hash salt;
//! a fixed project and factor select one deterministic sample. Additive counts
//! are event totals, distinct persons, sums (which may be negative or
//! fractional), and the actor counts of funnels, retention, stickiness and
//! lifecycle (including cohort size and the negative dormant count). A ratio of
//! two additive estimates keeps the sample ratio, since `p` cancels.
//!
//! Distinct sessions and distinct property values are not additive over
//! actors: a session can span several actors and a value can be held by
//! several, so their sample counts are reported unscaled and are lower bounds.
//! Averages, medians, percentiles, funnel conversion rates and conversion times
//! are computed on the sample and are not multiplied.
//!
//! A formula is evaluated over its inputs as the query returns them: an
//! additive series is already multiplied by `1 / p`, an unscaled series is its
//! sample count. `A + B` and `A × 100` over totals are therefore scaled, and
//! `Total / UniqueSessions` is `(C_A / p) / sessions_S`.

use serde::{Deserialize, Serialize};

use crate::Sampling;

/// Slots of the deterministic `cityHash64 % 1_000_000` predicate.
pub(crate) const SAMPLE_SLOTS: u64 = 1_000_000;

/// Name of the bound `UInt64` parameter that carries `kept_slots` into SQL.
pub(crate) const KEPT_PARAMETER: &str = "sample_kept";

/// The placeholder every sampled statement reads `kept_slots` from.
pub(crate) fn kept_placeholder() -> String {
    format!("{{{KEPT_PARAMETER}:UInt64}}")
}

/// `aggregate × 1_000_000 / kept_slots` as a Float64 SQL expression, for an
/// additive series under sampling. The multiplication is exact for counts
/// below 2^53, so the single division is the only rounding.
pub(crate) fn extrapolate_sql(aggregate: &str) -> String {
    format!(
        "(toFloat64({aggregate}) * {SAMPLE_SLOTS} / {})",
        kept_placeholder()
    )
}

/// What the caller asked for, and what the predicate actually kept.
///
/// `effective_factor` is `kept_slots / 1_000_000`, so repeated runs of the
/// same factor select the same actors and the UI can label the estimate with
/// the rate the counts were scaled by. `method` is `actor`: one decision per
/// resolved identity; events with no distinct id share one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SamplingEstimate {
    /// The requested fraction, in `(0, 1)`.
    pub requested_factor: f64,
    /// `kept_slots / 1_000_000`, the rate additive counts were divided by.
    pub effective_factor: f64,
    /// Hash slots the predicate kept. At least 1 and at most 999_999.
    pub kept_slots: u64,
    /// `actor`. Event rows of one actor are kept or dropped together.
    pub method: String,
}

impl SamplingEstimate {
    /// The estimate for an explicit factor in `(0, 1)`, or `None` when the
    /// request is exact (absent, or `1`). The single place `kept_slots` is
    /// computed.
    pub(crate) fn from_request(sampling: Option<&Sampling>) -> Option<Self> {
        let factor = sampling?.factor;
        if !(factor > 0.0 && factor < 1.0) {
            return None;
        }
        let kept_slots = ((factor * SAMPLE_SLOTS as f64).round() as u64).clamp(1, SAMPLE_SLOTS - 1);
        Some(Self {
            requested_factor: factor,
            effective_factor: kept_slots as f64 / SAMPLE_SLOTS as f64,
            kept_slots,
            method: "actor".to_owned(),
        })
    }

    /// `count × 1_000_000 / kept_slots` for a funnel, retention, stickiness or
    /// lifecycle count, rounded to the nearest integer with halves up. The
    /// result fields are integers, so the rounding is the only estimate error
    /// beyond sampling itself.
    pub fn scale_count(&self, count: u64) -> u64 {
        let scaled = round_div(
            count as u128 * SAMPLE_SLOTS as u128,
            self.kept_slots as u128,
        );
        u64::try_from(scaled).unwrap_or(u64::MAX)
    }

    /// As [`SamplingEstimate::scale_count`], for a signed count such as the
    /// negative lifecycle `dormant` count. Scales the magnitude and keeps the sign.
    pub fn scale_signed(&self, count: i64) -> i64 {
        let scaled = i64::try_from(self.scale_count(count.unsigned_abs())).unwrap_or(i64::MAX);
        if count < 0 { -scaled } else { scaled }
    }
}

/// `numerator / denominator` rounded to the nearest integer, halves up.
fn round_div(numerator: u128, denominator: u128) -> u128 {
    (2 * numerator + denominator) / (2 * denominator)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn estimate(factor: f64) -> SamplingEstimate {
        SamplingEstimate::from_request(Some(&Sampling { factor })).unwrap()
    }

    #[test]
    fn integer_counts_round_to_nearest_with_halves_up() {
        // 1 × 1_000_000 / 600_000 = 1.67 rounds to 2, not 1 as truncation gives.
        assert_eq!(estimate(0.6).scale_count(1), 2);
        // 1 × 1_000_000 / 400_000 = 2.5 rounds up to 3.
        assert_eq!(estimate(0.4).scale_count(1), 3);
        assert_eq!(estimate(0.4).scale_signed(-1), -3);
    }
}

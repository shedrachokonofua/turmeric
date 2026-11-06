//! Opt-in actor sampling and its extrapolation.
//!
//! The sample itself is the guarded event leaf ([`crate::source::Source`]).
//! This module only records the request and scales additive counts after
//! execution. Absence and `factor = 1` are exact: no predicate, no metadata,
//! no scaling. An explicit factor in `(0, 1)` keeps every event of an actor
//! whose `cityHash64(project_id, actor) % 1_000_000` falls below
//! `round(factor × 1_000_000)`, then multiplies additive counts by
//! `1_000_000 / kept`.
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
//! Additive counts are event totals, distinct persons, sums, and the actor
//! counts of funnels, retention, stickiness and lifecycle (including cohort size
//! and dormant). Each actor contributes independently, so a count over the kept
//! actors times `1 / effective_factor` is unbiased. Distinct sessions and
//! distinct property values are not additive over actors: a session can span
//! several actors and a value can be held by several, so their sample counts are
//! reported unscaled and are lower bounds. Averages, medians, percentiles, funnel
//! conversion rates and conversion times are computed on the sample and are not
//! multiplied. A formula is computed on already extrapolated count series and
//! unscaled numeric aggregates, so a ratio of two counts keeps the ratio.

use serde::{Deserialize, Serialize};

use crate::Sampling;

/// Slots of the deterministic `cityHash64 % 1_000_000` predicate.
pub(crate) const SAMPLE_SLOTS: u64 = 1_000_000;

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
    /// Hash slots the predicate kept. Always at least 1.
    pub kept_slots: u64,
    /// `actor`. Event rows of one actor are kept or dropped together.
    pub method: String,
}

impl SamplingEstimate {
    pub(crate) fn from_request(sampling: Option<&Sampling>) -> Option<Self> {
        let factor = sampling?.factor;
        if !(factor > 0.0 && factor < 1.0) {
            return None;
        }
        let kept_slots = (factor * SAMPLE_SLOTS as f64).round() as u64;
        let kept_slots = kept_slots.clamp(1, SAMPLE_SLOTS - 1);
        Some(Self {
            requested_factor: factor,
            effective_factor: kept_slots as f64 / SAMPLE_SLOTS as f64,
            kept_slots,
            method: "actor".to_owned(),
        })
    }

    pub fn scale_count(&self, count: u64) -> u64 {
        scale_count(count, self.kept_slots)
    }

    pub fn scale_signed(&self, count: i64) -> i64 {
        let negative = count < 0;
        let scaled = scale_count(count.unsigned_abs(), self.kept_slots);
        let scaled = i64::try_from(scaled).unwrap_or(i64::MAX);
        if negative { -scaled } else { scaled }
    }

    /// `count × 1_000_000 / kept_slots`, as the fractional aggregate a Trends
    /// count series returns. Exact when the sample count divides the scale.
    pub(crate) fn scale_number(&self, count: u64) -> serde_json::Number {
        let numerator = (count as u128) * (SAMPLE_SLOTS as u128);
        let value = numerator / self.kept_slots as u128;
        let remainder = numerator % self.kept_slots as u128;
        if remainder == 0
            && let Ok(value) = u64::try_from(value)
        {
            return value.into();
        }
        let scaled = count as f64 * SAMPLE_SLOTS as f64 / self.kept_slots as f64;
        serde_json::Number::from_f64(scaled).unwrap_or_else(|| 0.into())
    }
}

fn scale_count(count: u64, kept_slots: u64) -> u64 {
    let scaled = (count as u128) * (SAMPLE_SLOTS as u128) / kept_slots as u128;
    u64::try_from(scaled).unwrap_or(u64::MAX)
}

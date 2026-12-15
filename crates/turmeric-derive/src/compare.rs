//! Window & release comparison (spec §13 Release Guard / Release Health).

use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Aggregate health metrics for one time window or release.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct WindowMetrics {
    pub label: String,
    pub sessions: u64,
    pub error_sessions: u64,
    pub total_errors: u64,
    pub network_errors: u64,
    pub avg_frustration: f64,
    pub p75_lcp_ms: f64,
    pub p75_inp_ms: f64,
    pub p75_cls: f64,
    /// Map of error fingerprint → `(count, sample_message)`.
    pub error_fingerprints: BTreeMap<String, (u64, String)>,
}

impl WindowMetrics {
    pub fn crash_free_rate(&self) -> Option<f64> {
        if self.sessions == 0 {
            None
        } else {
            Some(self.sessions.saturating_sub(self.error_sessions) as f64 / self.sessions as f64)
        }
    }

    pub fn errors_per_session(&self) -> f64 {
        if self.sessions == 0 {
            0.0
        } else {
            (self.total_errors as f64) / (self.sessions as f64)
        }
    }
}

/// Before/after delta for a single metric.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct MetricDelta {
    pub metric: String,
    pub before: f64,
    pub after: f64,
    pub delta: f64,
    pub pct_change: Option<f64>,
    pub regressed: bool,
}

/// Change in one error fingerprint between windows.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct FingerprintDelta {
    pub fingerprint: String,
    pub sample_message: String,
    pub before_count: u64,
    pub after_count: u64,
    pub is_new: bool,
}

/// Complete regression report comparing two windows or releases.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ReleaseComparison {
    pub before: WindowMetrics,
    pub after: WindowMetrics,
    pub insufficient_data: bool,
    pub crash_free_before: Option<f64>,
    pub crash_free_after: Option<f64>,
    pub deltas: Vec<MetricDelta>,
    pub regressed: bool,
    pub new_or_spiking_errors: Vec<FingerprintDelta>,
}

/// Compare `before` and `after` windows and flag regressions.
pub fn compare_windows(before: WindowMetrics, after: WindowMetrics) -> ReleaseComparison {
    let crash_free_before = before.crash_free_rate();
    let crash_free_after = after.crash_free_rate();

    let insufficient_data = before.sessions.min(after.sessions) < 30;
    let deltas = if insufficient_data {
        vec![]
    } else {
        vec![
            delta_higher_is_better(
                "crash_free_rate",
                crash_free_before.unwrap_or_default(),
                crash_free_after.unwrap_or_default(),
                0.01,
            ),
            delta_lower_is_better(
                "errors_per_session",
                before.errors_per_session(),
                after.errors_per_session(),
                0.05,
            ),
            delta_lower_is_better(
                "avg_frustration",
                before.avg_frustration,
                after.avg_frustration,
                2.0,
            ),
            delta_lower_is_better("p75_lcp_ms", before.p75_lcp_ms, after.p75_lcp_ms, 250.0),
            delta_lower_is_better("p75_inp_ms", before.p75_inp_ms, after.p75_inp_ms, 50.0),
            delta_lower_is_better("p75_cls", before.p75_cls, after.p75_cls, 0.05),
        ]
    };

    let mut new_or_spiking_errors = Vec::new();
    for (fp, (after_count, msg)) in &after.error_fingerprints {
        let before_count = before
            .error_fingerprints
            .get(fp)
            .map(|(c, _)| *c)
            .unwrap_or(0);
        if insufficient_data || *after_count < 3 {
            continue;
        }
        let is_new = before_count == 0;
        let spiking = before_count > 0
            && *after_count as f64 / after.sessions as f64
                >= before_count as f64 / before.sessions as f64 * 1.5;
        if is_new || spiking {
            new_or_spiking_errors.push(FingerprintDelta {
                fingerprint: fp.clone(),
                sample_message: msg.clone(),
                before_count,
                after_count: *after_count,
                is_new,
            });
        }
    }
    new_or_spiking_errors.sort_by_key(|a| std::cmp::Reverse(a.after_count));
    new_or_spiking_errors.truncate(20);

    let regressed = deltas.iter().any(|d| d.regressed) || !new_or_spiking_errors.is_empty();

    ReleaseComparison {
        before,
        after,
        insufficient_data,
        crash_free_before,
        crash_free_after,
        deltas,
        regressed,
        new_or_spiking_errors,
    }
}

fn delta_lower_is_better(
    metric: &str,
    before: f64,
    after: f64,
    min_abs_regression: f64,
) -> MetricDelta {
    let delta = after - before;
    let pct_change = if before.abs() > f64::EPSILON {
        Some((delta / before) * 100.0)
    } else {
        None
    };
    MetricDelta {
        metric: metric.into(),
        before,
        after,
        delta,
        pct_change,
        regressed: delta >= min_abs_regression,
    }
}

fn delta_higher_is_better(metric: &str, before: f64, after: f64, min_abs_drop: f64) -> MetricDelta {
    let delta = after - before;
    let pct_change = if before.abs() > f64::EPSILON {
        Some((delta / before) * 100.0)
    } else {
        None
    };
    MetricDelta {
        metric: metric.into(),
        before,
        after,
        delta,
        pct_change,
        regressed: -delta >= min_abs_drop,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flags_new_errors_and_crash_free_drop() {
        let mut before = WindowMetrics {
            label: "v1.0".into(),
            sessions: 100,
            error_sessions: 1,
            total_errors: 1,
            ..Default::default()
        };
        before
            .error_fingerprints
            .insert("fp1".into(), (1, "old".into()));

        let mut after = WindowMetrics {
            label: "v1.1".into(),
            sessions: 100,
            error_sessions: 8,
            total_errors: 12,
            ..Default::default()
        };
        after
            .error_fingerprints
            .insert("fp1".into(), (1, "old".into()));
        after
            .error_fingerprints
            .insert("fp2".into(), (11, "TypeError: x is undefined".into()));

        let report = compare_windows(before, after);
        assert!(report.regressed);
        assert_eq!(report.new_or_spiking_errors.len(), 1);
        assert!(report.new_or_spiking_errors[0].is_new);
        assert_eq!(report.new_or_spiking_errors[0].fingerprint, "fp2");
    }
}

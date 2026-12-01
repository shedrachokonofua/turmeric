//! Derived session intelligence and frontend debugging analyses (spec §13, §14).
//!
//! Pure, deterministic derivations over captured session telemetry (events,
//! network requests, symbolicated errors/console logs, Web Vitals, and joined
//! backend OpenTelemetry spans):
//! - [`dossier`]: compact, citeable chronological session timeline + Markdown dossier
//! - [`repro`]: reproducible bug bundle with HAR 1.2, actions, errors, vitals, and traces
//! - [`root_cause`]: click-to-root-cause correlation (frustrated click → network → OTel span)
//! - [`patterns`]: Drain3-style log/error/URL template clustering
//! - [`compare`]: before/after window and release regression comparison (Release Guard)

pub mod compare;
pub mod dossier;
pub mod patterns;
pub mod repro;
pub mod root_cause;
pub mod types;

pub use compare::{
    FingerprintDelta, MetricDelta, ReleaseComparison, WindowMetrics, compare_windows,
};
pub use dossier::{DossierEntry, KeyMoment, SessionDossier, build_dossier};
pub use patterns::{PatternCluster, cluster_messages, normalize_template};
pub use repro::{HarEntry, HarLog, ReproAction, ReproBundle, build_repro_bundle};
pub use root_cause::{CausalLink, RootCauseFinding, RootCauseReport, analyze_root_cause};
pub use types::{
    DebugError, DebugEvent, DebugNetwork, DebugSessionSummary, DebugTraceSpan, DebugVital,
    SessionBundleInput,
};

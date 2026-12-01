//! Serde types of insight spec v1. Field docs are the schema descriptions.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Absolute instants, or a window ending now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DateRange {
    /// `[since, until)`.
    Absolute {
        /// RFC 3339 instant, inclusive.
        since: String,
        /// RFC 3339 instant, exclusive.
        until: String,
    },
    /// The `count` most recent `unit`s, ending now. `1 day` is today so far
    /// only when the unit is calendar-aligned by the compiler; the spec just
    /// records the window.
    Relative { count: u32, unit: RangeUnit },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RangeUnit {
    Hour,
    Day,
    Week,
    Month,
}

/// Bucket width. Ordered finest to coarsest.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum Interval {
    Minute,
    Hour,
    Day,
    Week,
    Month,
}

impl Interval {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Minute => "minute",
            Self::Hour => "hour",
            Self::Day => "day",
            Self::Week => "week",
            Self::Month => "month",
        }
    }
}

/// A typed comparison. The operator must be legal for the value's type;
/// [`crate::validate`] rejects the rest. `values` holds the comparison data
/// and is never interpreted as SQL.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PropertyFilter {
    /// `event` reads the event payload, `person` the resolved person, `group`
    /// a group property of `group_type`.
    pub source: FilterSource,
    /// Group type key, required when `source` is `group` and otherwise absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_type: Option<String>,
    /// Property key. A leading `$` is a reserved property (`$browser`, `$pathname`).
    pub key: String,
    pub operator: FilterOperator,
    /// Comparison data. Empty for `is_set` / `is_not_set`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub values: Vec<FilterValue>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FilterSource {
    Event,
    Person,
    Group,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FilterOperator {
    Is,
    IsNot,
    Contains,
    NotContains,
    Regex,
    NotRegex,
    Gt,
    Gte,
    Lt,
    Lte,
    IsSet,
    IsNotSet,
}

impl FilterOperator {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Is => "is",
            Self::IsNot => "is_not",
            Self::Contains => "contains",
            Self::NotContains => "not_contains",
            Self::Regex => "regex",
            Self::NotRegex => "not_regex",
            Self::Gt => "gt",
            Self::Gte => "gte",
            Self::Lt => "lt",
            Self::Lte => "lte",
            Self::IsSet => "is_set",
            Self::IsNotSet => "is_not_set",
        }
    }

    pub fn is_presence(self) -> bool {
        matches!(self, Self::IsSet | Self::IsNotSet)
    }

    pub fn is_text(self) -> bool {
        matches!(
            self,
            Self::Contains | Self::NotContains | Self::Regex | Self::NotRegex
        )
    }

    pub fn is_order(self) -> bool {
        matches!(self, Self::Gt | Self::Gte | Self::Lt | Self::Lte)
    }
}

/// One typed filter datum. The tag is the type the operator is checked against.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "type",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum FilterValue {
    String(String),
    Number(f64),
    Bool(bool),
    /// RFC 3339 instant.
    DateTime(String),
}

impl FilterValue {
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::String(_) => "string",
            Self::Number(_) => "number",
            Self::Bool(_) => "bool",
            Self::DateTime(_) => "date_time",
        }
    }
}

/// Identified bot traffic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum BotHandling {
    /// Keep every event.
    #[default]
    Include,
    /// Drop events the bot taxonomy classifies as automated.
    Exclude,
    /// Keep only those events.
    Only,
}

impl BotHandling {
    pub fn is_include(&self) -> bool {
        matches!(self, Self::Include)
    }
}

/// Opt-in sampling. `factor` is the fraction of rows read, in `(0, 1]`.
/// The compiler extrapolates and the UI labels the result; this spec only
/// records the request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Sampling {
    /// Fraction of rows read. `1` reads everything; values below `1` opt in.
    pub factor: f64,
}

/// Keep the `n` largest buckets. Everything else is one bucket named `other`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TopLimit {
    #[schemars(range(min = 1))]
    pub n: u32,
    /// Bucket label for the folded remainder. Always the literal `other`.
    pub other: OtherBucket,
}

/// The only legal label for the folded remainder, so a spec cannot rename it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum OtherBucket {
    Other,
}

/// What the chart computes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InsightKind {
    Trends(Trends),
    Funnels(Funnels),
    Retention(Retention),
    Paths(Paths),
    Stickiness(Stickiness),
    Lifecycle(Lifecycle),
}

// ---------------------------------------------------------------------------
// Trends
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Trends {
    /// Series in letter order: index 0 is `A`.
    pub series: Vec<Series>,
    /// Arithmetic over the series letters. Absent means each series is plotted
    /// on its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub formula: Option<String>,
    /// At most one breakdown. Absent means a single series per math.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub breakdown: Option<Breakdown>,
    /// Also compute the immediately previous window of the same length.
    #[serde(default, skip_serializing_if = "is_false")]
    pub compare_previous: bool,
    /// Running total within the range, per series and breakdown bucket.
    #[serde(default, skip_serializing_if = "is_false")]
    pub cumulative: bool,
    pub display: TrendsDisplay,
}

fn is_false(value: &bool) -> bool {
    !value
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum Series {
    /// A captured event name.
    Event { name: String, math: Math },
    /// A saved virtual event, referenced by its definition name.
    VirtualEvent { name: String, math: Math },
    /// A saved action (a retroactive predicate over autocapture), by name.
    Action { name: String, math: Math },
}

/// Aggregation of one series.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Math {
    /// Count of matching events.
    Total,
    /// Distinct resolved persons.
    UniquePersons,
    /// Distinct sessions.
    UniqueSessions,
    /// Sum of numeric property `key`.
    Sum { key: String },
    /// Average of numeric property `key`.
    Avg { key: String },
    /// Min of numeric property `key`.
    Min { key: String },
    /// Max of numeric property `key`.
    Max { key: String },
    /// Median of numeric property `key`.
    Median { key: String },
    /// Percentile `p` (1..=100) of numeric property `key`.
    Percentile { key: String, p: u8 },
    /// Distinct values of property `key`.
    UniqueProperty { key: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "by", rename_all = "snake_case")]
pub enum Breakdown {
    /// An event property.
    Event { key: String },
    /// A person property.
    Person { key: String },
    /// A group property of `group_type`.
    Group { group_type: String, key: String },
    /// Membership of a cohort. The cohort itself is a later milestone; the
    /// spec names it so the contract has a place for it.
    Cohort { name: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TrendsDisplay {
    Number,
    Bar,
    Line,
}

// ---------------------------------------------------------------------------
// Funnels
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Funnels {
    /// Ordered step list. At least two steps.
    pub steps: Vec<FunnelStep>,
    pub order: FunnelOrder,
    /// How long a person has to finish the funnel after entering it.
    pub conversion_window: Duration,
    /// Steps that disqualify a conversion when seen inside the window.
    /// `step` is the 1-based funnel step *after* which the exclusion applies,
    /// through the next step.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclusions: Vec<Exclusion>,
    /// A property that must hold the same value across every step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold_constant: Option<PropertyRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub breakdown: Option<Breakdown>,
    /// Also return the distribution of time between the first and last step.
    #[serde(default, skip_serializing_if = "is_false")]
    pub time_to_convert: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum FunnelStep {
    Event { name: String },
    VirtualEvent { name: String },
    Action { name: String },
}

/// `Ordered` requires the step sequence and allows other events between steps;
/// repeated and overlapping steps take distinct occurrences. `Unordered`
/// ignores order. `Strict` requires the sequence with nothing else between
/// steps. Ordered rows order equal whole seconds by earliest matching step,
/// then UUID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FunnelOrder {
    Ordered,
    Unordered,
    Strict,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Exclusion {
    pub step: FunnelStep,
    /// 1-based index of the funnel step after which this event excludes.
    pub after_step: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Duration {
    pub count: u32,
    pub unit: DurationUnit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DurationUnit {
    Minute,
    Hour,
    Day,
    Week,
    Month,
}

/// A property named without an operator, used where the chart holds a value
/// constant or breaks down by it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PropertyRef {
    pub source: FilterSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_type: Option<String>,
    pub key: String,
}

// ---------------------------------------------------------------------------
// Retention
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Retention {
    pub start: RetentionEvent,
    pub returning: RetentionEvent,
    /// Cohort brackets, in `unit`, strictly ascending and starting at the
    /// first return. Empty means one bracket per interval across the range
    /// (the compiler decides how many; the spec records "default").
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub brackets: Vec<u32>,
    pub unit: RetentionUnit,
    /// Count persons, or distinct groups of `group_type`.
    pub aggregation: Aggregation,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum RetentionEvent {
    Event { name: String },
    VirtualEvent { name: String },
    Action { name: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RetentionUnit {
    Day,
    Week,
    Month,
}

impl RetentionUnit {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Day => "day",
            Self::Week => "week",
            Self::Month => "month",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "by", rename_all = "snake_case")]
pub enum Aggregation {
    Person,
    Group { group_type: String },
}

// ---------------------------------------------------------------------------
// Paths
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Paths {
    pub direction: PathDirection,
    /// Where a forward path begins. Required when `direction` is `forward`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start: Option<PathPoint>,
    /// Where a reverse path ends. Required when `direction` is `reverse`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<PathPoint>,
    /// Cleaning rules, applied in order to page paths and endpoint labels.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cleaning: Vec<PathCleaning>,
    /// Endpoint patterns listed by name. Every live saved pattern of the project
    /// applies as well; a listed name whose latest version is tombstoned is
    /// ignored, and a listed name with no saved row is its own pattern text.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub endpoint_patterns: Vec<String>,
    /// How many steps to follow from the anchor.
    pub max_steps: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PathDirection {
    Forward,
    Reverse,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum PathPoint {
    /// A pageview whose `$pathname` equals `path`.
    Url { path: String },
    /// An event whose name equals `name`, including the SDK's own `$` events.
    Event { name: String },
    /// A saved endpoint pattern, by its definition name.
    Endpoint { pattern: String },
}

/// One cleaning rule: replace the matched span of a path or endpoint label with
/// `alias`. `alias` may contain `\1`..`\9`, which must name a group the pattern
/// defines.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PathCleaning {
    /// RE2 pattern, matched against the page path. Rust-only syntax is refused.
    pub pattern: String,
    /// Replacement for the matched span only.
    pub alias: String,
}

// ---------------------------------------------------------------------------
// Stickiness
// ---------------------------------------------------------------------------

/// How many distinct intervals inside the range a person did the event,
/// bucketed (1 of N, 2 of N, …).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Stickiness {
    pub event: RetentionEvent,
    /// Count persons, or distinct groups of `group_type`.
    pub aggregation: Aggregation,
}

// ---------------------------------------------------------------------------
// Lifecycle
// ---------------------------------------------------------------------------

/// Exactly one state per actor per interval: `new` (first ever), `returning`
/// (also seen in the previous interval), `resurrecting` (seen before, absent
/// in the previous interval), `dormant` (seen in the previous interval, absent
/// now).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Lifecycle {
    pub event: RetentionEvent,
    pub aggregation: Aggregation,
}

//! Semantic failures of an insight spec, shaped so an API can return them as
//! RFC 9457 problem details without this crate depending on HTTP.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;

/// Why a well-typed insight spec is not a valid query.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InsightError {
    #[error("compiler does not support {feature}")]
    Unsupported { feature: String },
    #[error("invalid compiler context: {detail}")]
    CompileContext { detail: String },
    #[error("{selector} is hidden by the project's access policy and is required for {feature}")]
    RestrictedInput { selector: String, feature: String },
    #[error("insight JSON is not the spec: {0}")]
    Json(String),
    #[error("unsupported insight version {found}; this contract is version {expected}")]
    Version { found: u32, expected: u32 },
    #[error("absolute date range ends at {until}, which is not after {since}")]
    DateOrder { since: String, until: String },
    #[error("absolute date {value:?} is not an RFC 3339 instant")]
    InvalidInstant { value: String },
    #[error("relative date range of {count} {unit} is empty")]
    EmptyRange { count: u32, unit: String },
    #[error(
        "interval {interval} is finer than the range allows: at most {max} buckets, this range needs {buckets}"
    )]
    IntervalTooFine {
        interval: String,
        buckets: u32,
        max: u32,
    },
    #[error("retention {unit} window spans {buckets} units; at most {max} are supported")]
    RetentionWindow {
        unit: String,
        buckets: u32,
        max: u32,
    },
    #[error("formula {formula:?} references series {letter}, which is not defined")]
    UnknownSeries { formula: String, letter: char },
    #[error("formula {formula:?} must reference at least one series")]
    FormulaWithoutSeries { formula: String },
    #[error("formula {formula:?} is not valid formula syntax")]
    FormulaSyntax { formula: String },
    #[error("formula expands past the compiler's SQL size bound")]
    FormulaTooLarge,
    #[error("a funnel needs at least 2 steps, found {found}")]
    FunnelSteps { found: usize },
    #[error("funnel exclusion step {step} is outside the step list (1..={steps})")]
    ExclusionStep { step: u32, steps: usize },
    #[error("retention brackets must be in strictly ascending order, in {unit} units")]
    RetentionBrackets { unit: String },
    #[error("a path needs a start point going forward or an end point going in reverse")]
    PathAnchor,
    #[error(
        "path cleaning rule {index} alias {alias:?} uses group {group}, which the pattern does not define"
    )]
    PathAliasGroup {
        index: usize,
        alias: String,
        group: u32,
    },
    #[error("sampling factor must be between 0 (exclusive) and 1 (inclusive), found {factor}")]
    SamplingFactor { factor: String },
    #[error("top-N limit must be at least 1, found {limit}")]
    TopLimit { limit: u32 },
    #[error("filter operator {operator} is not valid for a {type_name} value")]
    FilterOperator { operator: String, type_name: String },
    #[error("{kind} {name:?} is not defined in this project")]
    UnknownDefinition { kind: String, name: String },
    #[error("{kind} {name:?} was deleted from this project")]
    DeletedDefinition { kind: String, name: String },
    #[error(
        "derived property {name:?} is defined by both a property rule and a lookup table; delete one"
    )]
    AmbiguousDefinition { name: String },
    #[error("{kind} {name:?} cannot be expanded: {detail}")]
    InvalidDefinition {
        kind: String,
        name: String,
        detail: String,
    },
    #[error("derived reference misuse: {detail}")]
    DerivedReference { detail: String },
    #[error(
        "event name {name:?} uses the reserved `virtual:` prefix; use a virtual_event or action series"
    )]
    ReservedEventName { name: String },
    #[error(
        "path cleaning rule {index} pattern {pattern:?} is not a valid RE2-compatible regex: {detail}"
    )]
    PathPattern {
        index: usize,
        pattern: String,
        detail: String,
    },
    #[error(
        "path cleaning rule {index} alias {alias:?} is not a valid replacement: a backslash must be followed by a digit 1 to 9 or another backslash"
    )]
    PathAlias { index: usize, alias: String },
    #[error("path max_steps must be between 1 and {max}, found {max_steps}")]
    PathSteps { max_steps: u32, max: u32 },
    #[error("a path takes at most {max} {list}, found {found}")]
    PathRules {
        list: &'static str,
        found: usize,
        max: usize,
    },
    /// A project saves more live endpoint patterns than a path query applies.
    #[error("a project keeps at most {max} saved endpoint patterns, found {found}")]
    SavedPatternLimit { found: usize, max: usize },
    /// The cleaning rules together could multiply a page label past the limit.
    #[error("path cleaning rules could expand a label {expansion} times; at most {max} is allowed")]
    PathExpansion { expansion: u64, max: u64 },
    /// A path point names a value longer than a stored step label can be, so
    /// no step could ever match it and the anchor would silently select
    /// nothing.
    #[error("path {point} value is {found} bytes; a step label is at most {max}")]
    PathPointLabel {
        point: &'static str,
        found: usize,
        max: usize,
    },
}

impl From<serde_json::Error> for InsightError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error.to_string())
    }
}

impl InsightError {
    /// Stable machine code for the `type` URI and problem `code` field.
    pub fn code(&self) -> &'static str {
        match self {
            Self::Json(_) => "invalid-json",
            Self::Unsupported { .. } => "unsupported-feature",
            Self::CompileContext { .. } => "invalid-compile-context",
            Self::RestrictedInput { .. } => "restricted-input",
            Self::Version { .. } => "unsupported-version",
            Self::DateOrder { .. } => "date-order",
            Self::InvalidInstant { .. } => "invalid-instant",
            Self::EmptyRange { .. } => "empty-range",
            Self::IntervalTooFine { .. } => "interval-too-fine",
            Self::RetentionWindow { .. } => "retention-window",
            Self::UnknownSeries { .. } => "unknown-series",
            Self::FormulaWithoutSeries { .. } => "formula-without-series",
            Self::FormulaSyntax { .. } => "formula-syntax",
            Self::FormulaTooLarge => "formula-too-large",
            Self::FunnelSteps { .. } => "funnel-steps",
            Self::ExclusionStep { .. } => "exclusion-step",
            Self::RetentionBrackets { .. } => "retention-brackets",
            Self::PathAnchor => "path-anchor",
            Self::PathPattern { .. } => "path-pattern",
            Self::PathAlias { .. } => "path-alias",
            Self::PathSteps { .. } => "path-steps",
            Self::PathRules { .. } => "path-rules",
            Self::SavedPatternLimit { .. } => "saved-pattern-limit",
            Self::PathExpansion { .. } => "path-expansion",
            Self::PathPointLabel { .. } => "path-point-label",
            Self::PathAliasGroup { .. } => "path-alias-group",
            Self::SamplingFactor { .. } => "sampling-factor",
            Self::TopLimit { .. } => "top-limit",
            Self::FilterOperator { .. } => "filter-operator",
            Self::UnknownDefinition { .. } => "unknown-definition",
            Self::DeletedDefinition { .. } => "deleted-definition",
            Self::AmbiguousDefinition { .. } => "ambiguous-definition",
            Self::InvalidDefinition { .. } => "invalid-definition",
            Self::DerivedReference { .. } => "invalid-derived-reference",
            Self::ReservedEventName { .. } => "reserved-event-name",
        }
    }

    fn pointers(&self) -> Vec<&str> {
        match self {
            Self::Json(_) => vec!["/"],
            Self::Unsupported { .. }
            | Self::CompileContext { .. }
            | Self::RestrictedInput { .. } => {
                vec!["/"]
            }
            Self::Version { .. } => vec!["/version"],
            Self::DateOrder { .. } | Self::EmptyRange { .. } | Self::InvalidInstant { .. } => {
                vec!["/date_range"]
            }
            Self::IntervalTooFine { .. } => vec!["/interval", "/date_range"],
            Self::RetentionWindow { .. } => vec!["/date_range", "/insight/unit"],
            Self::UnknownSeries { .. }
            | Self::FormulaWithoutSeries { .. }
            | Self::FormulaSyntax { .. }
            | Self::FormulaTooLarge => {
                vec!["/insight/formula"]
            }
            Self::FunnelSteps { .. } => vec!["/insight/steps"],
            Self::ExclusionStep { .. } => vec!["/insight/exclusions"],
            Self::RetentionBrackets { .. } => vec!["/insight/brackets"],
            Self::PathAnchor => vec!["/insight"],
            Self::PathPattern { .. } | Self::PathAlias { .. } => vec!["/insight/cleaning"],
            Self::PathSteps { .. } => vec!["/insight/max_steps"],
            Self::PathRules { list, .. } => vec![if *list == "cleaning rules" {
                "/insight/cleaning"
            } else {
                "/insight/endpoint_patterns"
            }],
            Self::SavedPatternLimit { .. } => vec!["/insight"],
            Self::PathExpansion { .. } => vec!["/insight/cleaning"],
            Self::PathPointLabel { point, .. } => vec![if *point == "start" {
                "/insight/start"
            } else {
                "/insight/end"
            }],
            Self::PathAliasGroup { index, .. } => {
                // The index is carried in the detail; the pointer stays the list.
                let _ = index;
                vec!["/insight/cleaning"]
            }
            Self::SamplingFactor { .. } => vec!["/sampling/factor"],
            Self::TopLimit { .. } => vec!["/limit"],
            Self::FilterOperator { .. } => vec!["/filters"],
            Self::UnknownDefinition { .. }
            | Self::DeletedDefinition { .. }
            | Self::AmbiguousDefinition { .. }
            | Self::InvalidDefinition { .. }
            | Self::DerivedReference { .. }
            | Self::ReservedEventName { .. } => vec!["/insight"],
        }
    }
}

/// RFC 9457 problem details for one [`InsightError`]. `type` is a URN, not
/// `about:blank`, so a client can branch on the semantic rule that failed.
/// Status is 400: the document was understood and refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct InsightProblem {
    pub r#type: String,
    pub title: &'static str,
    pub status: u16,
    pub detail: String,
    pub code: &'static str,
    /// JSON pointers into the insight document.
    pub errors: Vec<ProblemPointer>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ProblemPointer {
    pub pointer: String,
    pub detail: String,
}

impl From<&InsightError> for InsightProblem {
    fn from(error: &InsightError) -> Self {
        let detail = error.to_string();
        Self {
            r#type: format!("urn:turmeric:insight:{}", error.code()),
            title: "Invalid insight spec",
            status: 400,
            code: error.code(),
            errors: error
                .pointers()
                .into_iter()
                .map(|pointer| ProblemPointer {
                    pointer: pointer.to_owned(),
                    detail: detail.clone(),
                })
                .collect(),
            detail,
        }
    }
}

impl InsightProblem {
    /// `application/problem+json` body.
    pub fn to_body(&self) -> serde_json::Value {
        json!({
            "type": self.r#type,
            "title": self.title,
            "status": self.status,
            "detail": self.detail,
            "code": self.code,
            "errors": self.errors,
        })
    }
}

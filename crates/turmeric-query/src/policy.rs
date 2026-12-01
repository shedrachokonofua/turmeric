//! Validated project access policies (spec §10, §11).
//!
//! A policy document is closed, typed data. It can hide physical event
//! columns, hide individual event or person JSON keys, and carry mandatory
//! typed data-view row predicates. It cannot contain SQL: values stay typed
//! and filters reuse the insight [`PropertyFilter`] semantics, including
//! null and presence behaviour.
//!
//! Selectors use explicit namespaces. Physical columns are `events.<column>`
//! over the closed [`ColumnSelector`] set. Hidden JSON keys are
//! `event.<key>` and `person.<key>`; the remainder after the first dot is the
//! exact, case-sensitive key, so keys may themselves contain dots. The
//! `group.<group_type>.<key>` namespace is reserved for the group store that
//! does not exist yet and is rejected with [`PolicyError::Unsupported`].
//! Derived properties (`derived:<name>`) are query-time definitions, not raw
//! data keys, and are rejected in policies so a definition edit cannot widen
//! or narrow a stored restriction.
//!
//! Multiple policies assigned to one subject intersect: every data-view
//! predicate applies (AND), while hidden selectors are unioned. An assignment
//! to a policy with no restrictions is still restricted, with an empty
//! restriction; only having no assignments is unrestricted within the
//! authorized project.

use std::collections::BTreeSet;
use std::fmt;
use std::str::FromStr;

use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use uuid::Uuid;

use crate::InsightError;
use crate::insight::{FilterSource, PropertyFilter};
use crate::resolve::DERIVED_PREFIX;
use crate::validate::check_filter;

/// The policy document version this crate validates.
pub const POLICY_VERSION: u32 = 1;

/// Most selectors one hidden-selector list may carry.
pub const MAX_POLICY_SELECTORS: usize = 128;
/// Most mandatory data-view predicates one policy may carry.
pub const MAX_POLICY_PREDICATES: usize = 64;
/// Longest raw JSON key or group type a selector may name.
pub const MAX_SELECTOR_LENGTH: usize = 512;

/// A physical event column a policy may hide. The set is closed to the
/// columns read surfaces expose today; `project_id` and internal retention
/// columns are deliberately not selectable.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, JsonSchema,
)]
pub enum ColumnSelector {
    #[serde(rename = "events.uuid")]
    EventsUuid,
    #[serde(rename = "events.event")]
    EventsEvent,
    #[serde(rename = "events.distinct_id")]
    EventsDistinctId,
    #[serde(rename = "events.session_id")]
    EventsSessionId,
    #[serde(rename = "events.ts")]
    EventsTs,
    #[serde(rename = "events.client_ts")]
    EventsClientTs,
    #[serde(rename = "events.received_at")]
    EventsReceivedAt,
    #[serde(rename = "events.properties")]
    EventsProperties,
    #[serde(rename = "events.groups")]
    EventsGroups,
    #[serde(rename = "events.person_properties")]
    EventsPersonProperties,
    #[serde(rename = "events.release")]
    EventsRelease,
    #[serde(rename = "events.trace_id")]
    EventsTraceId,
    #[serde(rename = "events.span_id")]
    EventsSpanId,
}

impl ColumnSelector {
    /// Every hideable column, in contract order.
    pub const ALL: [Self; 13] = [
        Self::EventsUuid,
        Self::EventsEvent,
        Self::EventsDistinctId,
        Self::EventsSessionId,
        Self::EventsTs,
        Self::EventsClientTs,
        Self::EventsReceivedAt,
        Self::EventsProperties,
        Self::EventsGroups,
        Self::EventsPersonProperties,
        Self::EventsRelease,
        Self::EventsTraceId,
        Self::EventsSpanId,
    ];

    /// The namespace-qualified selector a document writes.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::EventsUuid => "events.uuid",
            Self::EventsEvent => "events.event",
            Self::EventsDistinctId => "events.distinct_id",
            Self::EventsSessionId => "events.session_id",
            Self::EventsTs => "events.ts",
            Self::EventsClientTs => "events.client_ts",
            Self::EventsReceivedAt => "events.received_at",
            Self::EventsProperties => "events.properties",
            Self::EventsGroups => "events.groups",
            Self::EventsPersonProperties => "events.person_properties",
            Self::EventsRelease => "events.release",
            Self::EventsTraceId => "events.trace_id",
            Self::EventsSpanId => "events.span_id",
        }
    }
}

/// A JSON key a policy may hide. `Group` is parsed so the namespace stays
/// reserved, but validation rejects it until a group store exists.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum KeySelector {
    Event(String),
    Person(String),
    Group { group_type: String, key: String },
}

impl KeySelector {
    /// The `FilterSource` whose JSON object carries the key. Group selectors
    /// cannot be resolved yet.
    pub fn source(&self) -> FilterSource {
        match self {
            Self::Event(_) => FilterSource::Event,
            Self::Person(_) => FilterSource::Person,
            Self::Group { .. } => FilterSource::Group,
        }
    }

    /// The exact JSON key, without its namespace.
    pub fn key(&self) -> &str {
        match self {
            Self::Event(key) | Self::Person(key) | Self::Group { key, .. } => key,
        }
    }
}

impl fmt::Display for KeySelector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Event(key) => write!(f, "event.{key}"),
            Self::Person(key) => write!(f, "person.{key}"),
            Self::Group { group_type, key } => write!(f, "group.{group_type}.{key}"),
        }
    }
}

impl FromStr for KeySelector {
    type Err = PolicyError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if let Some(key) = value.strip_prefix("event.") {
            return Ok(Self::Event(key.to_owned()));
        }
        if let Some(key) = value.strip_prefix("person.") {
            return Ok(Self::Person(key.to_owned()));
        }
        if let Some(rest) = value.strip_prefix("group.") {
            let (group_type, key) = rest.split_once('.').ok_or_else(|| PolicyError::Invalid {
                detail: format!("group selector {value:?} must be group.<group_type>.<key>"),
            })?;
            return Ok(Self::Group {
                group_type: group_type.to_owned(),
                key: key.to_owned(),
            });
        }
        Err(PolicyError::Invalid {
            detail: format!(
                "selector {value:?} must use the event.<key>, person.<key> or reserved \
                 group.<group_type>.<key> namespace"
            ),
        })
    }
}

impl Serialize for KeySelector {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for KeySelector {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        value.parse().map_err(serde::de::Error::custom)
    }
}

fn check_key(key: &str) -> Result<(), PolicyError> {
    if key.is_empty() {
        return Err(PolicyError::Invalid {
            detail: "selector keys must not be empty".to_owned(),
        });
    }
    if key.len() > MAX_SELECTOR_LENGTH {
        return Err(PolicyError::Invalid {
            detail: format!("selector key exceeds {MAX_SELECTOR_LENGTH} bytes"),
        });
    }
    // The restriction digest delimits selectors with tab and newline, so a
    // key carrying either would collide with a different selector set.
    if key.chars().any(|ch| ch.is_control()) {
        return Err(PolicyError::Invalid {
            detail: "selector keys must not contain control characters".to_owned(),
        });
    }
    Ok(())
}

/// A validated, closed project access policy document.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PolicyDocument {
    /// Document version. Only [`POLICY_VERSION`] is accepted.
    pub version: u32,
    /// Physical columns to hide. Hidden columns read as NULL.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hidden_columns: Vec<ColumnSelector>,
    /// Event and person JSON keys to hide. Group selectors are reserved and
    /// rejected in this version.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(with = "Vec<String>")]
    pub hidden_keys: Vec<KeySelector>,
    /// Mandatory row predicates. Every entry must hold, and null semantics
    /// are the insight filter's.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub data_view: Vec<PropertyFilter>,
}

impl PolicyDocument {
    /// Parses and validates JSON bytes.
    pub fn parse(bytes: &[u8]) -> Result<Self, PolicyError> {
        let document: Self =
            serde_json::from_slice(bytes).map_err(|error| PolicyError::Json(error.to_string()))?;
        document.validate()?;
        Ok(document)
    }

    /// Parses and validates a JSON value, as the control plane reads it from
    /// Postgres or an HTTP request.
    pub fn parse_value(value: serde_json::Value) -> Result<Self, PolicyError> {
        let document: Self =
            serde_json::from_value(value).map_err(|error| PolicyError::Json(error.to_string()))?;
        document.validate()?;
        Ok(document)
    }

    /// Semantic validation: version, selector namespaces and limits, duplicate
    /// selectors, unsupported group and derived positions, and the shared
    /// typed filter rules.
    pub fn validate(&self) -> Result<(), PolicyError> {
        if self.version != POLICY_VERSION {
            return Err(PolicyError::Version {
                found: self.version,
                expected: POLICY_VERSION,
            });
        }
        if self.hidden_columns.len() > MAX_POLICY_SELECTORS {
            return Err(PolicyError::Invalid {
                detail: format!("hidden_columns has more than {MAX_POLICY_SELECTORS} selectors"),
            });
        }
        if self.hidden_keys.len() > MAX_POLICY_SELECTORS {
            return Err(PolicyError::Invalid {
                detail: format!("hidden_keys has more than {MAX_POLICY_SELECTORS} selectors"),
            });
        }
        if self.data_view.len() > MAX_POLICY_PREDICATES {
            return Err(PolicyError::Invalid {
                detail: format!("data_view has more than {MAX_POLICY_PREDICATES} predicates"),
            });
        }

        let mut columns = BTreeSet::new();
        for column in &self.hidden_columns {
            if !columns.insert(*column) {
                return Err(PolicyError::Invalid {
                    detail: format!("duplicate hidden column {:?}", column.as_str()),
                });
            }
        }
        let mut keys = BTreeSet::new();
        for key in &self.hidden_keys {
            if matches!(key, KeySelector::Group { .. }) {
                return Err(PolicyError::Unsupported {
                    feature: "group property selectors; no group store exists in this version"
                        .to_owned(),
                });
            }
            check_key(key.key())?;
            if key.key().starts_with(DERIVED_PREFIX) {
                return Err(PolicyError::Unsupported {
                    feature: "derived property selectors; policies address raw JSON keys only"
                        .to_owned(),
                });
            }
            if !keys.insert(key.clone()) {
                return Err(PolicyError::Invalid {
                    detail: format!("duplicate hidden key {key:?}"),
                });
            }
        }
        for filter in &self.data_view {
            if filter.source == FilterSource::Group {
                return Err(PolicyError::Unsupported {
                    feature: "group data-view predicates; no group store exists in this version"
                        .to_owned(),
                });
            }
            if filter.group_type.is_some() {
                return Err(PolicyError::Invalid {
                    detail: "group_type is only valid on a group filter, which this version does not support"
                        .to_owned(),
                });
            }
            check_key(&filter.key)?;
            if filter.key.starts_with(DERIVED_PREFIX) {
                return Err(PolicyError::Unsupported {
                    feature: "derived property selectors; policies address raw JSON keys only"
                        .to_owned(),
                });
            }
            check_filter(filter)?;
        }
        Ok(())
    }
}

/// Why a policy document is not valid. Rejections are explicit: unsupported
/// namespaces and positions have their own variant and never become an
/// accepted-but-ignored restriction.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PolicyError {
    #[error("access policy JSON is not the contract: {0}")]
    Json(String),
    #[error("unsupported access policy version {found}; this contract is version {expected}")]
    Version { found: u32, expected: u32 },
    #[error("access policy restriction is not supported: {feature}")]
    Unsupported { feature: String },
    #[error("invalid access policy restriction: {detail}")]
    Invalid { detail: String },
    #[error(transparent)]
    Filter(#[from] InsightError),
}

/// The member row or service account a policy assignment targets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "type", content = "id", rename_all = "snake_case")]
pub enum AccessSubject {
    Member(Uuid),
    ServiceAccount(Uuid),
}

impl AccessSubject {
    /// The `subject_type` value stored in Postgres.
    pub fn kind(self) -> &'static str {
        match self {
            Self::Member(_) => "member",
            Self::ServiceAccount(_) => "service_account",
        }
    }

    /// The member or service-account row id.
    pub fn id(self) -> Uuid {
        match self {
            Self::Member(id) | Self::ServiceAccount(id) => id,
        }
    }
}

/// Opaque identity of one resolved access context. `id` changes whenever the
/// subject's binding history, an active policy version, or an active document
/// changes, so a cache or capability key never resurrects an older context.
/// `revision` is the highest binding-event sequence for the subject in the
/// project; it is monotonic even across empty → bound → empty.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Authority {
    pub id: String,
    pub revision: i64,
}

/// The intersection of every active policy's mandatory restrictions.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Restrictions {
    /// Every predicate must hold; the order is canonical (by policy id).
    pub predicates: Vec<PropertyFilter>,
    /// Union of hidden physical columns, sorted and deduplicated.
    pub hidden_columns: Vec<ColumnSelector>,
    /// Union of hidden JSON keys, sorted and deduplicated.
    pub hidden_keys: Vec<KeySelector>,
}

impl Restrictions {
    /// True when an assigned policy contributes no actual restriction. The
    /// context is still restricted; only the absence of assignments is
    /// unrestricted.
    pub fn is_empty(&self) -> bool {
        self.predicates.is_empty() && self.hidden_columns.is_empty() && self.hidden_keys.is_empty()
    }
}

/// One active policy that contributed to an effective context.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffectivePolicy {
    pub policy_id: Uuid,
    pub version: i64,
    pub binding_id: Uuid,
    pub binding_sequence: i64,
}

/// Whether the subject has any policy assignments in the project.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum EffectiveScope {
    /// No assignments. This is the existing project isolation, not a global
    /// reader: the caller still authorizes the project.
    Unrestricted,
    /// At least one assignment. Restrictions may be empty while the policy
    /// document is empty; the distinction is deliberate.
    Restricted(Restrictions),
}

/// The resolved access context for one subject in one project.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EffectiveAccess {
    pub project_id: Uuid,
    pub subject: AccessSubject,
    pub authority: Authority,
    pub scope: EffectiveScope,
    /// Active policies, sorted by policy id.
    pub policies: Vec<EffectivePolicy>,
}

impl EffectiveAccess {
    pub fn is_unrestricted(&self) -> bool {
        matches!(self.scope, EffectiveScope::Unrestricted)
    }

    /// The mandatory predicates, empty when unrestricted.
    pub fn predicates(&self) -> &[PropertyFilter] {
        match &self.scope {
            EffectiveScope::Unrestricted => &[],
            EffectiveScope::Restricted(restrictions) => &restrictions.predicates,
        }
    }

    /// The hidden physical columns, empty when unrestricted.
    pub fn hidden_columns(&self) -> &[ColumnSelector] {
        match &self.scope {
            EffectiveScope::Unrestricted => &[],
            EffectiveScope::Restricted(restrictions) => &restrictions.hidden_columns,
        }
    }

    /// The hidden JSON keys, empty when unrestricted.
    pub fn hidden_keys(&self) -> &[KeySelector] {
        match &self.scope {
            EffectiveScope::Unrestricted => &[],
            EffectiveScope::Restricted(restrictions) => &restrictions.hidden_keys,
        }
    }
}

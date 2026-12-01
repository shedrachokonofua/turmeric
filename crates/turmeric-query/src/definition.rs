//! Closed retroactive definition documents (spec §11). Fields are typed data;
//! nothing here is interpreted as SQL. The API enforces these formats on PUT,
//! `spec/definition.schema.json` is generated from them, and compilation
//! (a later child) consumes them.
use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize, de};

use crate::{FilterSource, FilterValue, PropertyFilter};

/// PUT body. The URL kind selects the document variant.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DefinitionInput {
    pub definition: DefinitionDocument,
    /// Only lookup tables accept rows. Omission replaces rows with an empty map.
    #[serde(default)]
    pub rows: BTreeMap<String, FilterValue>,
    /// Owner claim for the definition (`^[a-z0-9_-]{1,64}$`). Absent keeps the stored
    /// owner, `null` releases it, and a string claims the definition for that owner.
    #[serde(
        default,
        deserialize_with = "turmeric_protocol::present::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Option<String>")]
    #[schemars(transform = without_default)]
    pub managed_by: Option<Option<String>>,
}

/// JSON Schema would read a default of `null` as "absent means release", but absent
/// keeps the stored owner. Publishing no default keeps clients from filling `null`.
fn without_default(schema: &mut schemars::Schema) {
    if let Some(object) = schema.as_object_mut() {
        object.remove("default");
    }
}

impl DefinitionInput {
    /// The URL kind must agree with the document variant; then the document's
    /// own rules apply. A mismatch is an error, never a reinterpretation.
    pub fn validate(&self, kind: &str) -> Result<(), String> {
        if self.definition.kind() != kind {
            return Err(format!(
                "definition is a {} document, not {kind}",
                self.definition.kind()
            ));
        }
        self.definition.validate()?;
        match &self.definition {
            DefinitionDocument::LookupTable(table) => table.validate_rows(&self.rows),
            _ if !self.rows.is_empty() => Err("rows are only allowed for lookup tables".into()),
            _ => Ok(()),
        }
    }
}

/// Exactly one definition document. The API kind selects the variant; the
/// deserializer dispatches on the variant's required field so a bad document
/// names the offending field rather than "no variant matched".
#[derive(Debug, Clone, PartialEq, Serialize, JsonSchema)]
#[serde(untagged)]
pub enum DefinitionDocument {
    VirtualEvent(VirtualEvent),
    PropertyRule(PropertyRule),
    LookupTable(LookupTable),
    EndpointPattern(EndpointPattern),
}

impl DefinitionDocument {
    /// The API route token this variant is accepted under.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::VirtualEvent(_) => "virtual-events",
            Self::PropertyRule(_) => "property-rules",
            Self::LookupTable(_) => "lookup-tables",
            Self::EndpointPattern(_) => "endpoint-patterns",
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        match self {
            Self::VirtualEvent(document) => document.validate(),
            Self::PropertyRule(document) => document.validate(),
            Self::LookupTable(document) => document.validate(),
            Self::EndpointPattern(document) => document.validate(),
        }
    }
}

// The `untagged` attribute is what `JsonSchema` derives the document
// alternatives from; the manual impl exists only for error quality.
impl<'de> Deserialize<'de> for DefinitionDocument {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        fn parse<T: serde::de::DeserializeOwned, E: de::Error>(
            value: serde_json::Value,
        ) -> Result<T, E> {
            serde_json::from_value(value).map_err(de::Error::custom)
        }
        let value = serde_json::Value::deserialize(deserializer)?;
        let object = value
            .as_object()
            .ok_or_else(|| de::Error::custom("definition must be a JSON object"))?;
        if object.contains_key("matchers") {
            Ok(Self::VirtualEvent(parse(value)?))
        } else if object.contains_key("expression") {
            Ok(Self::PropertyRule(parse(value)?))
        } else if object.contains_key("source") {
            Ok(Self::LookupTable(parse(value)?))
        } else {
            Ok(Self::EndpointPattern(parse(value)?))
        }
    }
}

/// OR of matchers; each matcher ANDs a raw event name with its filters.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct VirtualEvent {
    pub matchers: Vec<EventMatcher>,
}

impl VirtualEvent {
    fn validate(&self) -> Result<(), String> {
        if self.matchers.is_empty() {
            return Err("virtual event requires at least one matcher".into());
        }
        for matcher in &self.matchers {
            if matcher.event.trim().is_empty() || matcher.event.starts_with("virtual:") {
                return Err(
                    "matcher event must be a nonempty raw event; `virtual:` is reserved".into(),
                );
            }
            for filter in &matcher.filters {
                SourceProperty::of_filter(filter).validate()?;
                crate::validate::check_filter(filter).map_err(|error| error.to_string())?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EventMatcher {
    pub event: String,
    /// An empty list matches every occurrence of `event`.
    #[serde(default)]
    pub filters: Vec<PropertyFilter>,
}

/// A derived event property. The definition name is the property name.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PropertyRule {
    pub expression: Expression,
}

impl PropertyRule {
    fn validate(&self) -> Result<(), String> {
        self.expression.validate().map(|_| ())
    }
}

/// A closed expression grammar. There is no cast, function-call or SQL node;
/// missing or mistyped source values are null, and null propagates.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Expression {
    /// A constant carrying its own type.
    Literal { value: FilterValue },
    /// A raw property read, declared with the type it yields.
    Property {
        property: SourceProperty,
        value_type: ValueType,
    },
    /// Lowercases a string; another type or null yields null.
    Lower { value: Box<Expression> },
    /// Adds two numbers; another type or null yields null.
    Add {
        left: Box<Expression>,
        right: Box<Expression>,
    },
}

impl Expression {
    /// Check the grammar's types and that sources are raw properties. Returns
    /// the expression's result type.
    pub fn validate(&self) -> Result<ValueType, String> {
        match self {
            Self::Literal { value } => Ok(value_type(value)),
            Self::Property {
                property,
                value_type,
            } => {
                property.validate()?;
                Ok(*value_type)
            }
            Self::Lower { value } => {
                if value.validate()? != ValueType::String {
                    return Err("lower requires a string expression".into());
                }
                Ok(ValueType::String)
            }
            Self::Add { left, right } => {
                if left.validate()? != ValueType::Number || right.validate()? != ValueType::Number {
                    return Err("add requires two number expressions".into());
                }
                Ok(ValueType::Number)
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ValueType {
    String,
    Number,
    Bool,
    DateTime,
}

impl ValueType {
    fn as_str(self) -> &'static str {
        match self {
            Self::String => "string",
            Self::Number => "number",
            Self::Bool => "bool",
            Self::DateTime => "date_time",
        }
    }
}

fn value_type(value: &FilterValue) -> ValueType {
    match value {
        FilterValue::String(_) => ValueType::String,
        FilterValue::Number(_) => ValueType::Number,
        FilterValue::Bool(_) => ValueType::Bool,
        FilterValue::DateTime(_) => ValueType::DateTime,
    }
}

/// A raw property read. `derived:<name>` references are not sources: rules
/// and matchers read raw properties only, so derived dependencies cannot
/// form cycles.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SourceProperty {
    /// `event` reads the event payload, `person` the resolved person, `group`
    /// a group property of `group_type`.
    pub source: FilterSource,
    /// Group type key, required only when `source` is `group`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_type: Option<String>,
    /// Raw property key. A leading `$` is a reserved property.
    pub key: String,
}

impl SourceProperty {
    fn of_filter(filter: &PropertyFilter) -> Self {
        Self {
            source: filter.source,
            group_type: filter.group_type.clone(),
            key: filter.key.clone(),
        }
    }

    fn validate(&self) -> Result<(), String> {
        if self.key.trim().is_empty() || self.key.starts_with("derived:") {
            return Err(
                "source must name a nonempty raw property; `derived:` is a reference prefix".into(),
            );
        }
        if (self.source == FilterSource::Group) != self.group_type.is_some()
            || self
                .group_type
                .as_ref()
                .is_some_and(|group_type| group_type.trim().is_empty())
        {
            return Err("group_type is required only for group properties".into());
        }
        Ok(())
    }
}

/// A derived event property resolved through `lookup_rows`: exact string keys
/// in, the declared type out. Missing, null and non-string sources, and
/// missing rows, yield null.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LookupTable {
    pub source: SourceProperty,
    pub value_type: ValueType,
}

impl LookupTable {
    fn validate(&self) -> Result<(), String> {
        self.source.validate()
    }

    fn validate_rows(&self, rows: &BTreeMap<String, FilterValue>) -> Result<(), String> {
        self.validate()?;
        for (key, value) in rows {
            if key.trim().is_empty() {
                return Err("lookup row keys must not be empty".into());
            }
            let found = value_type(value);
            if found != self.value_type {
                return Err(format!(
                    "lookup row {key:?} is {}, not {}",
                    found.as_str(),
                    self.value_type.as_str()
                ));
            }
        }
        Ok(())
    }
}

/// Endpoint patterns are defined entirely by their name (the URL-encoded
/// pattern); the document carries no options.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EndpointPattern {}

impl EndpointPattern {
    fn validate(&self) -> Result<(), String> {
        Ok(())
    }
}

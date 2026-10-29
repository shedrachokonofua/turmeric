//! Closed retroactive definition documents. No field is interpreted as SQL.
use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::{FilterSource, FilterValue, PropertyFilter};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct VirtualEvent {
    /// OR of matchers; each matcher ANDs the event name with its filters.
    pub matchers: Vec<EventMatcher>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EventMatcher {
    pub event: String,
    #[serde(default)]
    pub filters: Vec<PropertyFilter>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PropertyRule {
    /// The definition's name is the derived event-property name.
    pub expression: Expression,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ValueType {
    String,
    Number,
    Bool,
    DateTime,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SourceProperty {
    pub source: FilterSource,
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_type: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Expression {
    Literal { value: FilterValue },
    Property { property: SourceProperty, value_type: ValueType },
    Lower { value: Box<Expression> },
    Add { left: Box<Expression>, right: Box<Expression> },
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LookupTable {
    /// Exact string-key lookup; missing/null/non-string source or missing row yields null.
    pub source: SourceProperty,
    pub value_type: ValueType,
}

/// The URL-encoded pattern is the definition name; there are no document options.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EndpointPattern {}

/// PUT body. The URL kind selects the corresponding document variant.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DefinitionInput {
    pub definition: DefinitionDocument,
    /// Only lookup tables accept rows. Omission replaces rows with an empty map.
    #[serde(default)]
    pub rows: BTreeMap<String, FilterValue>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum DefinitionDocument {
    VirtualEvent(VirtualEvent),
    PropertyRule(PropertyRule),
    LookupTable(LookupTable),
    EndpointPattern(EndpointPattern),
}

fn value_type(value: &FilterValue) -> ValueType {
    match value {
        FilterValue::String(_) => ValueType::String,
        FilterValue::Number(_) => ValueType::Number,
        FilterValue::Bool(_) => ValueType::Bool,
        FilterValue::DateTime(_) => ValueType::DateTime,
    }
}

impl SourceProperty {
    fn validate(&self) -> Result<(), String> {
        if self.key.trim().is_empty() || self.key.starts_with("derived:") {
            return Err("source must name a nonempty raw property, not a derived property".into());
        }
        if (self.source == FilterSource::Group) != self.group_type.is_some()
            || self.group_type.as_ref().is_some_and(|v| v.trim().is_empty())
        {
            return Err("group_type is required only for group properties".into());
        }
        Ok(())
    }
}

impl Expression {
    pub fn validate(&self) -> Result<ValueType, String> {
        match self {
            Self::Literal { value } => Ok(value_type(value)),
            Self::Property { property, value_type } => {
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

impl VirtualEvent {
    pub fn validate(&self) -> Result<(), String> {
        if self.matchers.is_empty() {
            return Err("virtual event requires at least one matcher".into());
        }
        for matcher in &self.matchers {
            if matcher.event.trim().is_empty() || matcher.event.starts_with("virtual:") {
                return Err("matcher must name a nonempty raw event".into());
            }
            for filter in &matcher.filters {
                SourceProperty {
                    source: filter.source,
                    key: filter.key.clone(),
                    group_type: filter.group_type.clone(),
                }.validate()?;
                crate::validate::check_filter(filter).map_err(|e| e.to_string())?;
            }
        }
        Ok(())
    }
}

impl LookupTable {
    pub fn validate(&self, rows: &BTreeMap<String, serde_json::Value>) -> Result<(), String> {
        self.source.validate()?;
        for value in rows.values() {
            let value: FilterValue = serde_json::from_value(value.clone()).map_err(|e| e.to_string())?;
            if value_type(&value) != self.value_type {
                return Err("lookup row value does not match value_type".into());
            }
        }
        Ok(())
    }
}

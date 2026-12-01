//! Fixed stored copies of frequently read captured event properties.
//!
//! The allowlist and the column names are compiler-owned. A request key is
//! never a column name: only an exact match of one of these logical keys, and
//! only when the read is the raw event `properties` column, uses the stored
//! column. Person snapshots, `derived_properties` and any other JSON column
//! keep the JSON functions even when the key text matches, so a same-named
//! person or derived property cannot read the event column.
//!
//! The stored column holds the string value, or `''` when the JSON value is
//! missing, null or not a string. That empty default is not presence.
//! Presence and type still come from `properties`. String comparisons read
//! the column directly. Raw JSON text re-encodes the column with
//! `toJSONString` and restores forward slashes, so breakdown, top-N and
//! unique-property bytes equal `JSONExtractRaw` of the writer's JSON. `''`
//! then means either an explicit empty string or a non-string, and the type
//! guard keeps them apart.
//!
//! A restricted surface grants the canonical event projection and its
//! sanitized `properties`, never these physical copies. Its capability selects
//! [`PropertyAccess::JsonOnly`], so every helper stays on the JSON column the
//! view exposes and never names `prop_*`: a hidden logical key would otherwise
//! be readable through its physical alias. `column` refuses every JSON column
//! other than the raw event `properties` column, and `JsonOnly` refuses every
//! stored column even for that one.

/// Logical captured key and its physical column, in projection order.
const COLUMNS: &[(&str, &str)] = &[
    ("$current_url", "prop_current_url"),
    ("$pathname", "prop_pathname"),
    ("$host", "prop_host"),
    ("$event_type", "prop_event_type"),
];

/// Physical columns the guarded events leaf must name. ClickHouse `SELECT *`
/// includes a `DEFAULT` column, but the sampled wrapper and a derived
/// `base.*` both drop a column that the inner select did not project, and a
/// restricted surface view does not contain these columns at all. The leaf
/// names them through [`PropertyAccess::clause`].
/// The one source convention for stored property columns. The project reader
/// has them; a restricted surface does not. Every property expression and
/// every explicit scan passes its access, so a restricted compilation never
/// names `prop_*` and a project compilation keeps the existing substitution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PropertyAccess {
    /// The guarded leaf carries the compiler-owned stored columns.
    StoredColumns,
    /// Read only the JSON column the source exposes. A restricted surface's
    /// sanitized `properties` is that column; its physical aliases are absent.
    JsonOnly,
}

impl PropertyAccess {
    /// The explicit leaf projection for an existing `SELECT` list.
    pub(crate) fn clause(self) -> &'static str {
        match self {
            Self::StoredColumns => ", prop_current_url, prop_pathname, prop_host, prop_event_type",
            Self::JsonOnly => "",
        }
    }

    fn allows_columns(self) -> bool {
        self == Self::StoredColumns
    }
}

/// The physical column for an exact raw-event key, if it is on the allowlist
/// and this access carries stored columns. A person snapshot is aliased to
/// `properties`, so `source` must be the event filter or the read stays on the
/// JSON text.
pub(crate) fn column(
    json: &str,
    key: &str,
    source: crate::insight::FilterSource,
    access: PropertyAccess,
) -> Option<&'static str> {
    if !access.allows_columns()
        || json != "properties"
        || source != crate::insight::FilterSource::Event
    {
        return None;
    }
    COLUMNS
        .iter()
        .find(|(logical, _)| *logical == key)
        .map(|(_, physical)| *physical)
}

/// String extraction: the stored column for an allowlisted event key when the
/// leaf carries the stored copies, otherwise `JSONExtractString` of the bound
/// key.
pub(crate) fn string_expr(
    json: &str,
    key: &str,
    bound: &str,
    source: crate::insight::FilterSource,
    access: PropertyAccess,
) -> String {
    match column(json, key, source, access) {
        Some(physical) => physical.to_owned(),
        None => format!("JSONExtractString({json}, {bound})"),
    }
}

/// Raw JSON of a present property. An allowlisted string value is re-encoded
/// from the stored column, so breakdown, top-N and unique-property reads use
/// the substitution too. `toJSONString` escapes a forward slash by default
/// while `JSONExtractRaw` keeps the writer's `serde_json` spelling, and the
/// raw bytes order ties; restoring `/` makes the two encodings equal for the
/// canonical JSON the writer stores. A present non-string stays
/// `JSONExtractRaw`, and so does every other JSON column and every restricted
/// read that has no stored columns.
pub(crate) fn present_raw_expr(
    json: &str,
    key: &str,
    bound: &str,
    source: crate::insight::FilterSource,
    access: PropertyAccess,
) -> String {
    match column(json, key, source, access) {
        Some(physical) => format!(
            "if(JSONType({json}, {bound}) = 'String', replaceAll(toJSONString({physical}), '\\\\/', '/'), JSONExtractRaw({json}, {bound}))"
        ),
        None => format!("JSONExtractRaw({json}, {bound})"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::insight::FilterSource;

    const EVENT: FilterSource = FilterSource::Event;
    const STORED: PropertyAccess = PropertyAccess::StoredColumns;
    const JSON: PropertyAccess = PropertyAccess::JsonOnly;

    #[test]
    fn only_an_exact_raw_event_key_uses_a_column() {
        assert_eq!(
            column("properties", "$current_url", EVENT, STORED),
            Some("prop_current_url")
        );
        assert_eq!(
            column("properties", "$pathname", EVENT, STORED),
            Some("prop_pathname")
        );
        assert_eq!(
            column("properties", "$host", EVENT, STORED),
            Some("prop_host")
        );
        assert_eq!(
            column("properties", "$event_type", EVENT, STORED),
            Some("prop_event_type")
        );
        assert_eq!(column("properties", "prop_pathname", EVENT, STORED), None);
        assert_eq!(column("properties", "$pathname ", EVENT, STORED), None);
        assert_eq!(column("properties", "n", EVENT, STORED), None);
        assert_eq!(
            column("person_properties", "$pathname", EVENT, STORED),
            None
        );
        assert_eq!(column("derived_properties", "$host", EVENT, STORED), None);
        assert_eq!(column("dp_props", "$current_url", EVENT, STORED), None);
        assert_eq!(
            column("breakdown_properties", "$event_type", EVENT, STORED),
            None
        );
        assert_eq!(column("profile", "$pathname", EVENT, STORED), None);
        assert_eq!(
            column("properties", "$pathname", FilterSource::Person, STORED),
            None
        );
        assert_eq!(
            column("properties", "$pathname", EVENT, JSON),
            None,
            "a restricted surface has no physical alias"
        );
    }

    #[test]
    fn string_extraction_keeps_json_for_every_other_read() {
        assert_eq!(
            string_expr("properties", "$host", "{p1:String}", EVENT, STORED),
            "prop_host"
        );
        assert_eq!(
            string_expr("properties", "email", "{p1:String}", EVENT, STORED),
            "JSONExtractString(properties, {p1:String})"
        );
        assert_eq!(
            string_expr(
                "properties",
                "$host",
                "{p1:String}",
                FilterSource::Person,
                STORED
            ),
            "JSONExtractString(properties, {p1:String})"
        );
        assert_eq!(
            string_expr("derived_properties", "$host", "{p1:String}", EVENT, STORED),
            "JSONExtractString(derived_properties, {p1:String})"
        );
        assert_eq!(
            string_expr("properties", "$pathname", "{p1:String}", EVENT, JSON),
            "JSONExtractString(properties, {p1:String})"
        );
        assert_eq!(
            present_raw_expr("properties", "$pathname", "{p1:String}", EVENT, STORED),
            "if(JSONType(properties, {p1:String}) = 'String', replaceAll(toJSONString(prop_pathname), '\\\\/', '/'), JSONExtractRaw(properties, {p1:String}))"
        );
        assert_eq!(
            present_raw_expr("properties", "n", "{p1:String}", EVENT, STORED),
            "JSONExtractRaw(properties, {p1:String})"
        );
        assert_eq!(
            present_raw_expr(
                "person_properties",
                "$pathname",
                "{p1:String}",
                EVENT,
                STORED
            ),
            "JSONExtractRaw(person_properties, {p1:String})"
        );
        assert_eq!(
            present_raw_expr("properties", "$pathname", "{p1:String}", EVENT, JSON),
            "JSONExtractRaw(properties, {p1:String})"
        );
    }

    #[test]
    fn a_leaf_without_stored_copies_never_names_them() {
        assert_eq!(
            string_expr("properties", "$host", "{p1:String}", EVENT, JSON),
            "JSONExtractString(properties, {p1:String})"
        );
        assert_eq!(
            present_raw_expr("properties", "$pathname", "{p1:String}", EVENT, JSON),
            "JSONExtractRaw(properties, {p1:String})"
        );
    }
}

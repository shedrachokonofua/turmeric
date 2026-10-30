//! Guarded table sources. Table names and all expressions are private compiler
//! tokens. There is deliberately no raw SQL source constructor: subqueries and
//! joins compose Sources, so the authenticated-project guard is structural on
//! every leaf (events and every definition mirror read, including
//! `lookup_rows`), not on the outer query.

/// Definition mirror parents. Their rows carry the document as JSON text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MirrorTable {
    VirtualEvents,
    PropertyRules,
    LookupTables,
}

impl MirrorTable {
    pub(crate) fn table(self) -> &'static str {
        match self {
            Self::VirtualEvents => "virtual_events",
            Self::PropertyRules => "property_rules",
            Self::LookupTables => "lookup_tables",
        }
    }

    /// The API kind token the rows are served under.
    pub(crate) fn kind(self) -> &'static str {
        match self {
            Self::VirtualEvents => "virtual-events",
            Self::PropertyRules => "property-rules",
            Self::LookupTables => "lookup-tables",
        }
    }
}

pub(crate) enum Table {
    Events,
    /// Latest version of each named parent, tombstones included so the caller
    /// can tell a deleted definition from an unknown one. `names` are bound
    /// placeholders, never name text.
    Mirror {
        table: MirrorTable,
        names: Vec<String>,
    },
    /// Live rows of one lookup table, latest version per key. `name` is a
    /// bound placeholder.
    LookupRows {
        name: String,
    },
}

pub(crate) enum Source {
    Table { table: Table, project_guard: bool },
    Subquery(Box<Source>),
}

impl Source {
    pub(crate) fn events() -> Self {
        Self::Subquery(Box::new(Self::Table {
            table: Table::Events,
            project_guard: true,
        }))
    }

    pub(crate) fn mirror(table: MirrorTable, names: Vec<String>) -> Self {
        Self::Table {
            table: Table::Mirror { table, names },
            project_guard: true,
        }
    }

    pub(crate) fn lookup_rows(name: String) -> Self {
        Self::Subquery(Box::new(Self::Table {
            table: Table::LookupRows { name },
            project_guard: true,
        }))
    }

    fn guarded(&self) -> bool {
        match self {
            Self::Table { project_guard, .. } => *project_guard,
            Self::Subquery(source) => source.guarded(),
        }
    }

    pub(crate) fn render(&self) -> String {
        assert!(self.guarded(), "unguarded table source");
        match self {
            Self::Table {
                table: Table::Events,
                ..
            } => "SELECT * FROM turmeric.events WHERE project_id = {project:String}".to_owned(),
            Self::Table {
                table: Table::Mirror { table, names },
                ..
            } => format!(
                "SELECT name, definition, deleted FROM turmeric.{} FINAL WHERE project_id = {{project:String}} AND name IN ({})",
                table.table(),
                names.join(", ")
            ),
            Self::Table {
                table: Table::LookupRows { name },
                ..
            } => format!(
                "SELECT key, value FROM turmeric.lookup_rows FINAL WHERE project_id = {{project:String}} AND name = {name} AND deleted = 0"
            ),
            Self::Subquery(source) => format!("({})", source.render()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    #[should_panic(expected = "unguarded table source")]
    fn rejects_nested_unguarded_source() {
        Source::Subquery(Box::new(Source::Table {
            table: Table::Events,
            project_guard: false,
        }))
        .render();
    }

    #[test]
    #[should_panic(expected = "unguarded table source")]
    fn rejects_unguarded_lookup_rows() {
        Source::Subquery(Box::new(Source::Table {
            table: Table::LookupRows {
                name: "{p1:String}".into(),
            },
            project_guard: false,
        }))
        .render();
    }
}

//! Guarded table sources. Table names and all expressions are private compiler
//! tokens. There is deliberately no raw SQL source constructor: subqueries and
//! joins compose Sources, so the authenticated-project guard is structural on
//! every leaf (events and every definition mirror read, including
//! `lookup_rows`), not on the outer query.
//!
//! Event reads share one sampling boundary. Absent sampling and `factor = 1`
//! render the unfiltered guarded events leaf. An explicit `factor` in `(0, 1)`
//! keeps an actor, and therefore every event of that actor, when
//! `cityHash64(project_id, actor) % 1_000_000 < {sample_kept}`. The bound
//! `sample_kept` is the `kept_slots` that [`crate::sampling`] computed once from
//! the request, so the predicate and the extrapolation share one value.
//! `actor` is the resolved identity (`dictGet` of `distinct_id`, the distinct
//! id itself until a merge). Events with no distinct id resolve to the empty
//! identity, which every person-based count already treats as one person, so
//! the sample keeps or drops them together. The predicate is on the leaf, so
//! person snapshots, derived joins and every insight kind see the same actors.
//! Definition mirrors and lookup rows are not event populations and are never
//! sampled.
//! The events leaf names the compiler-owned stored property columns. A
//! sampled wrapper's `SELECT *` and a derived `base.*` keep only columns the
//! inner select projected, so those columns are named on the leaf itself.
//! A restricted surface does not contain them. Its compiler reads the
//! surface view's sanitized `properties` and must not name these columns;
//! [`crate::materialized`] substitutes only when the caller says the leaf
//! carries them.

/// Definition mirror parents. Their rows carry the document as JSON text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MirrorTable {
    VirtualEvents,
    PropertyRules,
    LookupTables,
    EndpointPatterns,
}

impl MirrorTable {
    pub(crate) fn table(self) -> &'static str {
        match self {
            Self::VirtualEvents => "virtual_events",
            Self::PropertyRules => "property_rules",
            Self::LookupTables => "lookup_tables",
            Self::EndpointPatterns => "endpoint_patterns",
        }
    }

    /// The API kind token the rows are served under.
    pub(crate) fn kind(self) -> &'static str {
        match self {
            Self::VirtualEvents => "virtual-events",
            Self::PropertyRules => "property-rules",
            Self::LookupTables => "lookup-tables",
            Self::EndpointPatterns => "endpoint-patterns",
        }
    }
}

pub(crate) enum Table {
    Events,
    /// The surface view of a restricted reader: the canonical projection with
    /// the sanitized `properties`, project-guarded inside the view. It carries
    /// no stored property column, so a statement over it must not name one.
    Surface {
        /// Qualified, quoted view name from [`crate::compile_common::ReadLeaf`].
        view: String,
    },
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
    Table {
        table: Table,
        project_guard: bool,
    },
    /// Guarded events restricted to one deterministic actor sample.
    SampledEvents {
        inner: Box<Source>,
        /// Identity SQL. A compiler expression, never a document value.
        actor: String,
    },
    Subquery(Box<Source>),
}

impl Source {
    pub(crate) fn events() -> Self {
        Self::Subquery(Box::new(Self::Table {
            table: Table::Events,
            project_guard: true,
        }))
    }

    fn surface(view: &str) -> Self {
        Self::Subquery(Box::new(Self::Table {
            table: Table::Surface {
                view: view.to_owned(),
            },
            project_guard: true,
        }))
    }

    /// The events leaf every insight reads. `sampling` is the validated
    /// request: an exact request (absent or `1`) renders the unfiltered leaf,
    /// and an explicit `(0, 1)` factor filters actors by the bound
    /// `sample_kept`. `actor` is the resolved-person expression the kind
    /// already uses. The caller must bind `sample_kept` whenever this returns a
    /// sampled leaf; [`crate::compile_common::bind_sampling`] does so for the
    /// same request. A restricted leaf reads the surface view, so the same
    /// statement runs under the reader's column grants.
    pub(crate) fn sampled_events(
        leaf: &crate::ReadLeaf,
        sampling: Option<&crate::Sampling>,
        actor: &str,
    ) -> Self {
        let base = match &leaf.surface {
            Some(view) => Self::surface(view),
            None => Self::events(),
        };
        if crate::SamplingEstimate::from_request(sampling).is_none() {
            return base;
        }
        Self::SampledEvents {
            inner: Box::new(base),
            actor: actor.to_owned(),
        }
    }

    /// `source` with a `kept` column: 1 when the row's actor is in the sample,
    /// 0 otherwise. A sampled path marks the source it already reads, derived
    /// properties included, so the steps and the complete-session check share
    /// that one scan. The caller must bind `sample_kept`.
    pub(crate) fn marked(source: String, actor: &str) -> String {
        format!(
            "(SELECT *, toUInt8(cityHash64(project_id, {actor}) % {slots} < {kept}) AS kept FROM {source})",
            slots = crate::sampling::SAMPLE_SLOTS,
            kept = crate::sampling::kept_placeholder(),
        )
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
            Self::SampledEvents { inner, .. } | Self::Subquery(inner) => inner.guarded(),
        }
    }

    pub(crate) fn render(&self) -> String {
        assert!(self.guarded(), "unguarded table source");
        match self {
            Self::Table {
                table: Table::Events,
                ..
            } => format!(
                "SELECT *, {columns} FROM turmeric.events WHERE project_id = {{project:String}}",
                columns = crate::materialized::PROJECTION
            ),
            // The view guards itself; the predicate repeats the leaf guard so
            // every events leaf carries it structurally, not by trust.
            Self::Table {
                table: Table::Surface { view },
                ..
            } => format!("SELECT * FROM {view} WHERE project_id = {{project:String}}"),
            // An endpoint pattern's name is its `pattern` column and it carries
            // no document: `{}` is the only accepted definition. The latest
            // version of every live saved pattern comes back, and tombstones
            // only for the listed names, which need them to retire those
            // names. The filter sits inside the subquery, after `FINAL`
            // collapses versions, so unlisted tombstones never cross it. The
            // read returns at most one row past what a compile can apply, so a
            // project over the live limit is refused without loading its whole
            // list.
            Self::Table {
                table:
                    Table::Mirror {
                        table: MirrorTable::EndpointPatterns,
                        names,
                    },
                ..
            } => {
                let listed = if names.is_empty() {
                    String::new()
                } else {
                    format!(" OR pattern IN ({})", names.join(", "))
                };
                // Listed tombstones are at most `names.len()`, so with live rows
                // capped at the limit plus one, a truncated read holds more live
                // rows than the limit exactly when the project is over it.
                let limit = turmeric_protocol::MAX_ENDPOINT_PATTERNS + names.len() + 1;
                format!(
                    "SELECT name, definition, deleted FROM (SELECT pattern AS name, '{{}}' AS definition, deleted FROM turmeric.endpoint_patterns FINAL WHERE project_id = {{project:String}} AND (deleted = 0{listed})) LIMIT {limit}"
                )
            }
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
            Self::SampledEvents { inner, actor } => format!(
                "(SELECT * FROM {inner} WHERE cityHash64(project_id, {actor}) % {slots} < {kept})",
                inner = inner.render(),
                slots = crate::sampling::SAMPLE_SLOTS,
                kept = crate::sampling::kept_placeholder(),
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

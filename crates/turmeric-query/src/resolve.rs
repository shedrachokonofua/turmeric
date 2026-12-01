//! Project-scoped definition resolution (spec §8.3, §11).
//!
//! Virtual events, actions, property rules and lookup tables are resolved
//! retroactively at query time from the ClickHouse definition mirrors. This
//! module is the one shared convention every insight kind uses:
//!
//! 1. [`References::of_insight`] lists the definitions an insight names. A new
//!    kind extends it by calling the same `filters` / `series` / `breakdown`
//!    walkers; nothing else collects references.
//! 2. [`resolve`] reads exactly those definitions through guarded mirror
//!    sources (`FINAL`, tombstones classified, `project_id` guard) and returns
//!    [`Definitions`]. Unknown, deleted and invalid definitions are typed
//!    [`InsightError`]s.
//! 3. [`crate::compile_with`] expands them. Only compiler-owned expressions
//!    enter SQL text; names, keys and values are bound parameters.
//!
//! Mirror reads are eventually consistent, not read-your-writes.

use std::collections::{BTreeMap, BTreeSet};

use serde::Deserialize;

use crate::capability::{ReadCapability, ReadPlan};
use crate::compile::compile_with_read;
use crate::compile_common::{CompileContext, Parameter};
use crate::source::{MirrorTable, Source};
use crate::{
    Breakdown, Compiled, DefinitionDocument, FilterSource, Insight, InsightError, InsightKind,
    LookupTable, Math, PathPoint, Paths, PropertyFilter, PropertyRule, Series, VirtualEvent,
};

/// The prefix that selects a derived property in event-source keys.
pub(crate) const DERIVED_PREFIX: &str = "derived:";

/// The live definitions one compilation expands. Entries are validated
/// documents; absence means the definition is not available to the insight.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Definitions {
    virtual_events: BTreeMap<String, VirtualEvent>,
    rules: BTreeMap<String, PropertyRule>,
    lookups: BTreeMap<String, LookupTable>,
    /// Endpoint pattern rows the mirror returned, by name, mapped to whether
    /// the latest version is a tombstone. A name absent here is unknown.
    endpoint_patterns: BTreeMap<String, bool>,
}

impl Definitions {
    /// No definitions: every reference is an unknown-definition error.
    pub fn none() -> &'static Self {
        static NONE: Definitions = Definitions {
            virtual_events: BTreeMap::new(),
            rules: BTreeMap::new(),
            lookups: BTreeMap::new(),
            endpoint_patterns: BTreeMap::new(),
        };
        &NONE
    }

    /// Record an endpoint pattern by its name, with whether its latest version
    /// is a deleted tombstone. Endpoint patterns carry no document, so they are
    /// not added through [`Definitions::with`].
    pub fn with_endpoint_pattern(mut self, pattern: impl Into<String>, deleted: bool) -> Self {
        self.endpoint_patterns.insert(pattern.into(), deleted);
        self
    }

    /// `Some(deleted)` for a pattern the project defines, `None` when unknown.
    pub(crate) fn endpoint_pattern(&self, pattern: &str) -> Option<bool> {
        self.endpoint_patterns.get(pattern).copied()
    }

    /// The live endpoint patterns the project saved, in name order.
    pub(crate) fn live_endpoint_patterns(&self) -> impl Iterator<Item = &str> {
        self.endpoint_patterns
            .iter()
            .filter(|(_, deleted)| !**deleted)
            .map(|(name, _)| name.as_str())
    }

    /// Add one validated document under its name. A document that fails its
    /// own validation or is an endpoint pattern (never query input) is an
    /// invalid-definition error.
    pub fn with(
        mut self,
        name: impl Into<String>,
        document: DefinitionDocument,
    ) -> Result<Self, InsightError> {
        let name = name.into();
        document
            .validate()
            .map_err(|detail| invalid(document.kind(), &name, detail))?;
        match document {
            DefinitionDocument::VirtualEvent(document) => {
                self.virtual_events.insert(name, document);
            }
            DefinitionDocument::PropertyRule(document) => {
                self.rules.insert(name, document);
            }
            DefinitionDocument::LookupTable(document) => {
                self.lookups.insert(name, document);
            }
            DefinitionDocument::EndpointPattern(_) => {
                return Err(invalid(
                    "endpoint-patterns",
                    &name,
                    "endpoint patterns are not query definitions".into(),
                ));
            }
        }
        Ok(self)
    }

    pub(crate) fn virtual_event(&self, name: &str) -> Option<&VirtualEvent> {
        self.virtual_events.get(name)
    }

    pub(crate) fn rule(&self, name: &str) -> Option<&PropertyRule> {
        self.rules.get(name)
    }

    pub(crate) fn lookup(&self, name: &str) -> Option<&LookupTable> {
        self.lookups.get(name)
    }
}

fn invalid(kind: &str, name: &str, detail: String) -> InsightError {
    InsightError::InvalidDefinition {
        kind: kind.to_owned(),
        name: name.to_owned(),
        detail,
    }
}

/// The definition names an insight refers to, in deterministic order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct References {
    /// Virtual events and actions (an action is a UI alias for a virtual event).
    pub virtual_events: BTreeSet<String>,
    /// `derived:<name>` property names, prefix stripped exactly once.
    pub derived: BTreeSet<String>,
    /// Endpoint pattern names (the pattern text) used as a start or end point,
    /// and every entry of `endpoint_patterns`. Each is classified against the
    /// project's mirror: a tombstoned latest version retires the name.
    pub endpoint_patterns: BTreeSet<String>,
    /// Whether every live endpoint pattern the project saved applies. A Paths
    /// insight sets it: its labels use the saved patterns whether or not it
    /// lists them.
    pub live_endpoint_patterns: bool,
}

impl References {
    /// Every definition the insight names, including the project's test-account
    /// rules when the insight applies them (`filter_test_accounts`). The rules
    /// are read from the authenticated project, never the document, and they
    /// add references only when applied: an unapplied rule naming a deleted
    /// definition must not fail an unrelated query. Kinds the compiler does not
    /// yet support add their own series/step walkers here.
    pub fn of_insight(
        insight: &Insight,
        test_accounts: &[PropertyFilter],
    ) -> Result<Self, InsightError> {
        let mut references = Self::default();
        references.filters(&insight.filters)?;
        if insight.filter_test_accounts {
            references.filters(test_accounts)?;
        }
        if let InsightKind::Trends(trends) = &insight.insight {
            for series in &trends.series {
                references.series(series)?;
            }
            if let Some(breakdown) = &trends.breakdown {
                references.breakdown(breakdown)?;
            }
        }
        if let InsightKind::Funnels(funnels) = &insight.insight {
            for step in &funnels.steps {
                references.funnel_step(step)?;
            }
            for exclusion in &funnels.exclusions {
                references.funnel_step(&exclusion.step)?;
            }
            if let Some(held) = &funnels.hold_constant {
                references.property(held.source, &held.key)?;
            }
            if let Some(breakdown) = &funnels.breakdown {
                references.breakdown(breakdown)?;
            }
        }
        match &insight.insight {
            InsightKind::Paths(paths) => {
                references.paths(paths)?;
            }
            InsightKind::Retention(retention) => {
                references.retention_event(&retention.start)?;
                references.retention_event(&retention.returning)?;
            }
            InsightKind::Stickiness(stickiness) => {
                references.retention_event(&stickiness.event)?;
            }
            InsightKind::Lifecycle(lifecycle) => {
                references.retention_event(&lifecycle.event)?;
            }
            _ => {}
        }
        Ok(references)
    }

    pub fn retention_event(&mut self, event: &crate::RetentionEvent) -> Result<(), InsightError> {
        match event {
            crate::RetentionEvent::Event { name } => {
                if name.starts_with("virtual:") {
                    return Err(InsightError::ReservedEventName { name: name.clone() });
                }
                Ok(())
            }
            crate::RetentionEvent::VirtualEvent { name }
            | crate::RetentionEvent::Action { name } => {
                self.virtual_events.insert(name.clone());
                Ok(())
            }
        }
    }

    pub fn filters(&mut self, filters: &[PropertyFilter]) -> Result<(), InsightError> {
        for filter in filters {
            self.property(filter.source, &filter.key)?;
        }
        Ok(())
    }

    fn paths(&mut self, paths: &Paths) -> Result<(), InsightError> {
        for point in [paths.start.as_ref(), paths.end.as_ref()]
            .into_iter()
            .flatten()
        {
            match point {
                PathPoint::Url { .. } => {}
                PathPoint::Event { .. } => {
                    // The prefix is reserved only where a point type can name
                    // a virtual event. A path point names the raw event, and
                    // ingest stores a name beginning with `virtual:`, so the
                    // anchor has to be able to match it.
                }
                PathPoint::Endpoint { pattern } => {
                    self.endpoint_patterns.insert(pattern.clone());
                }
            }
        }
        self.endpoint_patterns
            .extend(paths.endpoint_patterns.iter().cloned());
        self.live_endpoint_patterns = true;
        Ok(())
    }

    pub fn series(&mut self, series: &Series) -> Result<(), InsightError> {
        match series {
            Series::Event { name, math } => {
                // `virtual:` is reserved for virtual events; as a raw event
                // name it would silently count nothing.
                if name.starts_with("virtual:") {
                    return Err(InsightError::ReservedEventName { name: name.clone() });
                }
                self.math(math)
            }
            Series::VirtualEvent { name, math } | Series::Action { name, math } => {
                self.virtual_events.insert(name.clone());
                self.math(math)
            }
        }
    }

    pub fn funnel_step(&mut self, step: &crate::FunnelStep) -> Result<(), InsightError> {
        match step {
            crate::FunnelStep::Event { name } => {
                if name.starts_with("virtual:") {
                    return Err(InsightError::ReservedEventName { name: name.clone() });
                }
                Ok(())
            }
            crate::FunnelStep::VirtualEvent { name } | crate::FunnelStep::Action { name } => {
                self.virtual_events.insert(name.clone());
                Ok(())
            }
        }
    }

    pub fn breakdown(&mut self, breakdown: &Breakdown) -> Result<(), InsightError> {
        match breakdown {
            Breakdown::Event { key } => self.property(FilterSource::Event, key),
            Breakdown::Person { key } => self.property(FilterSource::Person, key),
            Breakdown::Group { key, .. } => self.property(FilterSource::Group, key),
            Breakdown::Cohort { .. } => Ok(()),
        }
    }

    fn math(&mut self, math: &Math) -> Result<(), InsightError> {
        match math {
            Math::Total | Math::UniquePersons | Math::UniqueSessions => Ok(()),
            Math::Sum { key }
            | Math::Avg { key }
            | Math::Min { key }
            | Math::Max { key }
            | Math::Median { key }
            | Math::Percentile { key, .. }
            | Math::UniqueProperty { key } => self.property(FilterSource::Event, key),
        }
    }

    fn property(&mut self, source: FilterSource, key: &str) -> Result<(), InsightError> {
        if let Some(name) = derived_name(source, key)? {
            self.derived.insert(name.to_owned());
        }
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.virtual_events.is_empty()
            && self.derived.is_empty()
            && self.endpoint_patterns.is_empty()
            && !self.live_endpoint_patterns
    }
}

/// The derived property name a key refers to, if any. Derived properties are
/// event properties: a person or group position cannot reference one.
pub(crate) fn derived_name(source: FilterSource, key: &str) -> Result<Option<&str>, InsightError> {
    let Some(name) = key.strip_prefix(DERIVED_PREFIX) else {
        return Ok(None);
    };
    if source != FilterSource::Event {
        return Err(InsightError::DerivedReference {
            detail: format!(
                "`{key}` is a derived event property; person and group positions cannot reference it"
            ),
        });
    }
    if name.is_empty() {
        return Err(InsightError::DerivedReference {
            detail: "`derived:` must be followed by a definition name".into(),
        });
    }
    Ok(Some(name))
}

/// One guarded mirror read: SQL plus the typed parameters it binds. Built
/// before any I/O so tests can inspect every read's guard.
#[derive(Debug, Clone, PartialEq)]
pub struct MirrorRead {
    pub table: &'static str,
    pub sql: String,
    pub parameters: Vec<(String, Parameter)>,
}

/// The mirror reads resolving `references` needs, for an authenticated
/// `project_id` under the project-reader mapping.
pub fn mirror_reads(references: &References, project_id: &str) -> Vec<MirrorRead> {
    let read = match ReadPlan::project(project_id) {
        Ok(read) => read,
        Err(_) => return Vec::new(),
    };
    mirror_reads_with(references, read.project_id(), &read)
}

fn mirror_reads_with(
    references: &References,
    project_id: &str,
    read: &ReadPlan<'_>,
) -> Vec<MirrorRead> {
    let mut reads = Vec::new();
    for (table, names) in [
        (MirrorTable::VirtualEvents, &references.virtual_events),
        (MirrorTable::PropertyRules, &references.derived),
        (MirrorTable::LookupTables, &references.derived),
    ] {
        if !names.is_empty() {
            reads.push(mirror_read(table, names, project_id, read));
        }
    }
    // A Paths insight applies every live pattern the project saved, and each
    // listed name still needs its tombstone, so one read serves both.
    if references.live_endpoint_patterns || !references.endpoint_patterns.is_empty() {
        reads.push(mirror_read(
            MirrorTable::EndpointPatterns,
            &references.endpoint_patterns,
            project_id,
            read,
        ));
    }
    reads
}

/// One mirror read. Its names are bound parameters, never text.
fn mirror_read(
    table: MirrorTable,
    names: &BTreeSet<String>,
    project_id: &str,
    read: &ReadPlan<'_>,
) -> MirrorRead {
    let mut parameters = vec![(
        "project".to_owned(),
        Parameter::String(project_id.to_owned()),
    )];
    let mut placeholders = Vec::with_capacity(names.len());
    for (index, name) in names.iter().enumerate() {
        placeholders.push(format!("{{n{index}:String}}"));
        parameters.push((format!("n{index}"), Parameter::String(name.clone())));
    }
    MirrorRead {
        table: table.table(),
        sql: Source::mirror(table, placeholders).render(read),
        parameters,
    }
}

#[derive(clickhouse::Row, Deserialize, Debug, Clone)]
pub(crate) struct MirrorRow {
    pub name: String,
    pub definition: String,
    pub deleted: u8,
}

/// Rows returned by [`mirror_reads`], per table.
#[derive(Debug, Clone, Default)]
pub(crate) struct MirrorRows {
    pub virtual_events: Vec<MirrorRow>,
    pub rules: Vec<MirrorRow>,
    pub lookups: Vec<MirrorRow>,
    pub endpoints: Vec<MirrorRow>,
}

/// Classify mirror rows into [`Definitions`]. A reference with no row is
/// unknown, one whose latest version is a tombstone is deleted, and a stored
/// document that is not valid for its kind is invalid. A derived name live as
/// both a rule and a lookup is kept in both so compilation rejects it as
/// ambiguous; a name live in one and deleted in the other resolves to the
/// live one.
pub(crate) fn definitions_from_rows(
    references: &References,
    rows: &MirrorRows,
) -> Result<Definitions, InsightError> {
    let mut definitions = Definitions::default();
    for name in &references.virtual_events {
        let row = find(&rows.virtual_events, name);
        let row = live("virtual event", name, row.into_iter().collect())?;
        definitions =
            definitions.with(name.clone(), parse(MirrorTable::VirtualEvents, name, row)?)?;
    }
    for name in &references.derived {
        let candidates = [
            (MirrorTable::PropertyRules, find(&rows.rules, name)),
            (MirrorTable::LookupTables, find(&rows.lookups, name)),
        ];
        let any = candidates
            .iter()
            .filter_map(|(_, row)| *row)
            .collect::<Vec<_>>();
        live("derived property", name, any)?;
        for (table, row) in candidates {
            if let Some(row) = row.filter(|row| row.deleted == 0) {
                definitions = definitions.with(name.clone(), parse(table, name, row)?)?;
            }
        }
    }
    // An endpoint pattern carries no document. Each row the mirror returned is
    // recorded by name: a live row is a pattern the project saved and applies,
    // and a tombstoned row (only listed names come back tombstoned) retires its
    // name. A name with no row is unknown.
    for row in &rows.endpoints {
        definitions = definitions.with_endpoint_pattern(row.name.clone(), row.deleted != 0);
    }
    Ok(definitions)
}

fn find<'a>(rows: &'a [MirrorRow], name: &str) -> Option<&'a MirrorRow> {
    rows.iter().find(|row| row.name == name)
}

/// The live row among `rows`, or the typed reason there is none.
fn live<'a>(
    kind: &str,
    name: &str,
    rows: Vec<&'a MirrorRow>,
) -> Result<&'a MirrorRow, InsightError> {
    if let Some(row) = rows.iter().find(|row| row.deleted == 0) {
        return Ok(row);
    }
    let (kind, name) = (kind.to_owned(), name.to_owned());
    Err(if rows.is_empty() {
        InsightError::UnknownDefinition { kind, name }
    } else {
        InsightError::DeletedDefinition { kind, name }
    })
}

fn parse(
    table: MirrorTable,
    name: &str,
    row: &MirrorRow,
) -> Result<DefinitionDocument, InsightError> {
    let document: DefinitionDocument = serde_json::from_str(&row.definition)
        .map_err(|error| invalid(table.kind(), name, error.to_string()))?;
    if document.kind() != table.kind() {
        return Err(invalid(
            table.kind(),
            name,
            format!("stored document is a {} document", document.kind()),
        ));
    }
    Ok(document)
}

/// Resolution or execution failure.
#[derive(Debug, thiserror::Error)]
pub enum ResolveError {
    #[error(transparent)]
    Insight(#[from] InsightError),
    #[error("definition mirror read failed: {0}")]
    ClickHouse(#[from] clickhouse::error::Error),
}

async fn fetch(
    reader: &clickhouse::Client,
    read: &MirrorRead,
) -> Result<Vec<MirrorRow>, clickhouse::error::Error> {
    let mut query = reader.query(&read.sql);
    for (name, value) in &read.parameters {
        query = query.with_setting(format!("param_{name}"), value.transport());
    }
    query.fetch_all::<MirrorRow>().await
}

async fn resolve_with(
    capability: &(dyn ReadCapability + Send + Sync),
    read: &ReadPlan<'_>,
    context: &CompileContext<'_>,
    insight: &Insight,
) -> Result<Definitions, ResolveError> {
    crate::validate(insight)?;
    context.validate(read)?;
    let references = References::of_insight(insight, context.test_account_filters)?;
    let mut rows = MirrorRows::default();
    for mirror in mirror_reads_with(&references, context.project_id, read) {
        let fetched = fetch(capability.client(), &mirror).await?;
        match mirror.table {
            "virtual_events" => rows.virtual_events = fetched,
            "property_rules" => rows.rules = fetched,
            "lookup_tables" => rows.lookups = fetched,
            _ => rows.endpoints = fetched,
        }
    }
    Ok(definitions_from_rows(&references, &rows)?)
}

/// Read the definitions `insight` names through `capability`'s authenticated
/// client and closed source mapping. Tenant row policies remain defense in
/// depth; a restricted capability reads the same mirrors under its project
/// policy.
pub async fn resolve(
    capability: &(dyn ReadCapability + Send + Sync),
    context: &CompileContext<'_>,
    insight: &Insight,
) -> Result<Definitions, ResolveError> {
    let read = ReadPlan::from_capability(capability, context.project_id)?;
    resolve_with(capability, &read, context, insight).await
}

/// [`resolve`] then compile, both through the same trusted capability. This is
/// the entry point for API submission, the runner and every read path that
/// holds an authenticated project or restricted reader.
pub async fn compile_resolved(
    capability: &(dyn ReadCapability + Send + Sync),
    insight: &Insight,
    context: CompileContext<'_>,
) -> Result<Compiled, ResolveError> {
    let read = ReadPlan::from_capability(capability, context.project_id)?;
    let definitions = resolve_with(capability, &read, &context, insight).await?;
    Ok(compile_with_read(insight, context, &definitions, &read)?)
}

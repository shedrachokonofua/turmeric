// Paths compilation (spec §11). One path per session: the session's guarded
// events in `(ts, uuid)` order become steps. A `$pageview` with a string
// `$pathname` is that path; any other event, including the SDK's own `$`
// events, is its name. An endpoint pattern that matches the raw path names
// the pageview, and the cleaning rules then run over that label in order.
// Consecutive equal labels form one run. The anchor is the first run matching
// the start point in path direction: the first start match going forward, the
// last end match going in reverse. An optional opposite point stops the path
// inclusively. Positions run from the anchor (zero) through `max_steps`.
//
// The statement returns one row per (position, label, next label), counted
// over every session, and Rust folds those rows into nodes and edges. The
// continuation past `max_steps` is one row per label: only whether it exists
// is used, so its distinct next labels never add rows. One statement keeps
// one lease guard and one `read_rows` count.
//
// Sampling, when requested, marks the event source the query already reads,
// derived properties included, with each row's decision. A window over that one
// scan flags a session any dropped actor touches, and the steps keep the rest.
// The flag is computed over the scan's unfiltered step rows: the insight
// filters and the audience (bots, test accounts) ride the same scan as a
// per-row match column and apply only after the flag, so a person or derived
// filter cannot drop one actor's events before the window has seen them. A
// person filter's own profile stays the unsampled leaf, for the same reason.
// Session counts are not additive over actors (one session can span several),
// so the counts stay the sample's own counts and are not divided by the
// factor.

use std::collections::BTreeMap;

/// Most path result rows one query may return. As for funnels, the query asks
/// for one row past the bound, which proves the result too large.
const MAX_PATH_ROWS: u64 = 100_000;

/// Most decoded label bytes one path result may fold. The statement totals its
/// labels and fails past the bound, so a tail of huge pathnames cannot grow
/// the response — and the decoder's copy of it — without limit.
const MAX_PATH_LABEL_BYTES: u64 = 256 * 1024;
/// Most bytes a cleaning chain reads of one label. A pageview path (or matched
/// endpoint pattern) longer than this fails the query, so the chain's work per
/// row is its expansion bound times this cap, not times an ingested megabyte
/// string.
const MAX_CLEANING_INPUT_BYTES: u64 = turmeric_protocol::MAX_PATH_LABEL_BYTES as u64;
/// Most steps one session contributes to a path window. The statement's window
/// stages hold one session partition in memory at a time, and any event sender
/// can fill a session id of its choosing, so an uncapped session would hold
/// the query's memory hostage up to the reader profile's limit.
const MAX_PATH_SESSION_STEPS: u64 = 1_000;

/// One step of a path, at its position. Position zero is the anchor run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PathStep {
    pub index: u32,
    pub label: String,
}

/// A path position. `sessions` reached it; `drop_off` of them ended their path
/// there. A session that continues past `max_steps` is neither.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PathNode {
    pub index: u32,
    pub label: String,
    pub sessions: u64,
    pub drop_off: u64,
}

/// Sessions that moved from one position to the next.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PathEdge {
    pub source: PathStep,
    pub target: PathStep,
    pub sessions: u64,
}

/// Paths result. The wire shape has no envelope: `{"nodes": [...], "edges": [...]}`.
/// Nodes sort by position then label; edges by source position, source label,
/// then target label. Session counts are the sample's own counts: a session can
/// span actors, so they are not divided by the sampling factor.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PathsResult {
    pub nodes: Vec<PathNode>,
    pub edges: Vec<PathEdge>,
    /// Present only when an explicit factor below 1 sampled actors.
    /// Absence is an exact, unsampled result. The counts beside it are the
    /// sample's session counts, not an extrapolation.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub sampling: Option<crate::SamplingEstimate>,
}

/// An immutable compiled path query. Its parameters carry every user value.
#[derive(Debug)]
pub struct CompiledPaths {
    sql: String,
    parameters: Vec<(String, Parameter)>,
    max_steps: u32,
    sampling: Option<crate::SamplingEstimate>,
    binding: ReadBinding,
}

#[derive(Clone, clickhouse::Row, Deserialize)]
struct PathRow {
    step_index: u32,
    label: String,
    target: Option<String>,
    sessions: u64,
}

impl CompiledPaths {
    pub fn sql(&self) -> &str {
        &self.sql
    }

    pub fn parameters(&self) -> &[(String, Parameter)] {
        &self.parameters
    }

    async fn execute(
        &self,
        reader: &clickhouse::Client,
        lease_not_after: Option<chrono::DateTime<chrono::Utc>>,
        budget: Option<crate::result_budget::ResultBudget>,
    ) -> Result<(PathsResult, Option<u64>), clickhouse::error::Error> {
        let bounded = format!("{} LIMIT {}", self.sql, MAX_PATH_ROWS + 1);
        let sql = guarded_sql(&bounded, lease_not_after);
        let lease_guarded = lease_not_after.is_some();
        let mut query = reader.query(&sql);
        for (name, value) in &self.parameters {
            query = query.with_setting(format!("param_{name}"), value.transport());
        }
        let mut fold = PathFold::new(budget, &self.sampling, self.max_steps);
        let mut rows: u64 = 0;
        let read_rows = for_each_row(query, lease_guarded, |row: PathRow| {
            rows += 1;
            if rows > MAX_PATH_ROWS {
                return Err(clickhouse::error::Error::Custom(format!(
                    "path result exceeds {MAX_PATH_ROWS} rows; lower max_steps or add filters"
                )));
            }
            fold.push(row)
        })
        .await?;
        Ok((fold.finish()?, read_rows))
    }
}

/// Folds path rows into the result while charging its compact JSON against
/// the job budget. Nodes and edges are two lists of one object and share one
/// account. A node is reserved as its compact shell before it is stored, and
/// every count change re-reserves the node before the stored counts move, so
/// a counter gaining a digit is refused before it is retained and before the
/// next row is read. Closing replaces the reservation with the finished node;
/// an edge is reserved before it is kept.
struct PathFold {
    nodes: Vec<PathNode>,
    edges: Vec<PathEdge>,
    open: Option<PathNode>,
    charge: Charge,
    max_steps: u32,
    edges_seen: u64,
    sampling: Option<crate::SamplingEstimate>,
}

impl PathFold {
    fn new(
        budget: Option<crate::result_budget::ResultBudget>,
        sampling: &Option<crate::SamplingEstimate>,
        max_steps: u32,
    ) -> Self {
        Self {
            nodes: Vec::new(),
            edges: Vec::new(),
            open: None,
            charge: Charge::two_lists(
                budget,
                "{\"nodes\":[",
                "],\"edges\":[",
                &crate::result_budget::sampling_suffix(sampling),
            ),
            max_steps,
            edges_seen: 0,
            sampling: sampling.clone(),
        }
    }

    fn push(&mut self, row: PathRow) -> Result<(), clickhouse::error::Error> {
        let starts = self
            .open
            .as_ref()
            .is_none_or(|node| node.index != row.step_index || node.label != row.label);
        if starts {
            self.close_node()?;
            // The reserved node is the compact shell with empty counts. The
            // caller stores it only after the reservation fits.
            let shell = PathNode {
                index: row.step_index,
                label: row.label.clone(),
                sessions: 0,
                drop_off: 0,
            };
            self.charge.hold(&shell)?;
            self.open = Some(shell);
        }
        let node = self.open.as_mut().expect("a path row opens a node");
        // A count grows in decimal, so 9 to 10 adds a byte the shell
        // reservation did not cover. Reserve the node with the new counts
        // before storing them: a refusal leaves the stored node and the
        // reservation where the previous row left them, and the read stops.
        let mut grown = node.clone();
        grown.sessions += row.sessions;
        if row.target.is_none() {
            grown.drop_off += row.sessions;
        }
        self.charge.hold(&grown)?;
        *node = grown;
        if let Some(target) = row.target
            && row.step_index < self.max_steps
        {
            let edge = PathEdge {
                source: PathStep {
                    index: row.step_index,
                    label: row.label,
                },
                target: PathStep {
                    index: row.step_index + 1,
                    label: target,
                },
                sessions: row.sessions,
            };
            self.charge.reserve_second(&edge, self.edges_seen == 0)?;
            self.edges_seen += 1;
            self.edges.push(edge);
        }
        Ok(())
    }

    fn close_node(&mut self) -> Result<(), clickhouse::error::Error> {
        if let Some(done) = self.open.take() {
            self.charge.finish_piece(&done)?;
            self.nodes.push(done);
        }
        Ok(())
    }

    fn finish(mut self) -> Result<PathsResult, clickhouse::error::Error> {
        self.close_node()?;
        let suffix = crate::result_budget::sampling_suffix(&self.sampling);
        self.charge.second_list("],\"edges\":[", &suffix)?;
        Ok(PathsResult {
            nodes: self.nodes,
            edges: self.edges,
            sampling: self.sampling,
        })
    }
}

/// An endpoint pattern a path applies. Its name is the pattern text, such as
/// `/users/:id`. A segment of `*` or `:name` matches exactly one non-empty
/// path segment; every other segment matches itself.
struct Endpoint {
    pattern: String,
    /// Anchored RE2 expression over a whole pathname, bound as a parameter.
    regex: String,
    /// Literal segments. The most specific match wins: more literals first,
    /// then the pattern text.
    literals: usize,
}

impl Endpoint {
    /// The pattern a saved name denotes. A segment of `*` or `:name` matches
    /// exactly one non-empty path segment; every other segment matches itself. A
    /// saved name needs no leading slash: `$pathname` is free text at ingest, so
    /// a stored name must never make an unrelated query fail. A name past the
    /// byte cap is refused: its escaped form becomes a RE2 `match` that every
    /// later Paths query of the project compiles and runs.
    fn saved(pattern: &str) -> Result<Self, InsightError> {
        if pattern.len() > turmeric_protocol::MAX_ENDPOINT_PATTERN_BYTES {
            return Err(InsightError::InvalidDefinition {
                kind: "endpoint-patterns".into(),
                name: pattern.to_owned(),
                detail: format!(
                    "an endpoint pattern is at most {} bytes",
                    turmeric_protocol::MAX_ENDPOINT_PATTERN_BYTES
                ),
            });
        }
        let mut regex = String::from("^");
        let mut literals = 0;
        for (index, segment) in pattern.split('/').enumerate() {
            if index > 0 {
                regex.push('/');
            }
            if segment == "*" || segment.starts_with(':') {
                regex.push_str("[^/]+");
            } else {
                literals += 1;
                regex.push_str(&regex::escape(segment));
            }
        }
        regex.push('$');
        Ok(Self {
            pattern: pattern.to_owned(),
            regex,
            literals,
        })
    }

    /// The pattern an insight lists or anchors on. It must be an absolute path,
    /// as the pathnames it matches are.
    fn listed(pattern: &str) -> Result<Self, InsightError> {
        if !pattern.starts_with('/') {
            return Err(InsightError::InvalidDefinition {
                kind: "endpoint-patterns".into(),
                name: pattern.to_owned(),
                detail: "an endpoint pattern is an absolute path such as /users/:id".into(),
            });
        }
        Self::saved(pattern)
    }

    /// The pattern when the project defines it live. Unknown and deleted names
    /// are the errors every other definition kind gives. An endpoint *point*
    /// names a saved definition, so it always resolves this way.
    fn live(pattern: &str, definitions: &Definitions) -> Result<Self, InsightError> {
        match definitions.endpoint_pattern(pattern) {
            None => Err(InsightError::UnknownDefinition {
                kind: "endpoint-patterns".into(),
                name: pattern.to_owned(),
            }),
            Some(true) => Err(InsightError::DeletedDefinition {
                kind: "endpoint-patterns".into(),
                name: pattern.to_owned(),
            }),
            Some(false) => Self::listed(pattern),
        }
    }
}


/// The endpoint patterns one path applies, most specific first. Every live
/// pattern the project saved applies, listed or not, and a project keeps at most
/// `MAX_ENDPOINT_PATTERNS` of them, so each path statement stays bounded. A
/// listed name whose latest mirrored version is a tombstone is retired and
/// applies nothing; any other listed name is its own pattern text, saved or
/// not, and must be an absolute path. A pattern that serves as a start or end
/// point is a saved definition, must be live, and must be an absolute path.
fn applied_endpoints(
    paths: &Paths,
    definitions: &Definitions,
) -> Result<Vec<Endpoint>, InsightError> {
    let saved: Vec<&str> = definitions.live_endpoint_patterns().collect();
    if saved.len() > turmeric_protocol::MAX_ENDPOINT_PATTERNS {
        return Err(InsightError::SavedPatternLimit {
            found: saved.len(),
            max: turmeric_protocol::MAX_ENDPOINT_PATTERNS,
        });
    }
    let mut applied = BTreeMap::new();
    for name in saved {
        let endpoint = Endpoint::saved(name)?;
        applied.insert(endpoint.pattern.clone(), endpoint);
    }
    for name in &paths.endpoint_patterns {
        if definitions.endpoint_pattern(name) == Some(true) {
            continue;
        }
        let endpoint = Endpoint::listed(name)?;
        applied.insert(endpoint.pattern.clone(), endpoint);
    }
    for point in [paths.start.as_ref(), paths.end.as_ref()]
        .into_iter()
        .flatten()
    {
        if let PathPoint::Endpoint { pattern } = point {
            let endpoint = Endpoint::live(pattern, definitions)?;
            applied.insert(endpoint.pattern.clone(), endpoint);
        }
    }
    let mut endpoints: Vec<Endpoint> = applied.into_values().collect();
    endpoints.sort_by(|left, right| {
        right
            .literals
            .cmp(&left.literals)
            .then_with(|| left.pattern.cmp(&right.pattern))
    });
    Ok(endpoints)
}

/// The SQL predicate marking a step as `point`, over the `event` and
/// `page_path` columns of the page stage.
fn point_predicate(
    point: &PathPoint,
    definitions: &Definitions,
    parameters: &mut Vec<(String, Parameter)>,
) -> Result<String, InsightError> {
    Ok(match point {
        PathPoint::Url { path } => format!(
            "event = '$pageview' AND page_path = {}",
            bind(parameters, Parameter::String(path.clone()))
        ),
        PathPoint::Event { name } => format!(
            "event = {}",
            bind(parameters, Parameter::String(name.clone()))
        ),
        PathPoint::Endpoint { pattern } => {
            let endpoint = Endpoint::live(pattern, definitions)?;
            format!(
                "event = '$pageview' AND match(page_path, {})",
                bind(parameters, Parameter::String(endpoint.regex))
            )
        }
    })
}

/// The label of a `$pageview` step. The first endpoint pattern that matches the
/// raw path names it.
///
/// The label base of a `$pageview`: the first endpoint pattern whose match on
/// the capped path prefix names it, else that prefix. Endpoint matching reads
/// at most `MAX_CLEANING_INPUT_BYTES` of the stored `$pathname`, the same bound
/// the cleaning chain reads, so a stored over-long path costs no more matching
/// than a capped one. `page_path` is the JSON extraction of the bound
/// `$pathname` key, through the shared accessor so a restricted surface, which
/// grants no `prop_*` column, reads the JSON. The stored `''` is not presence,
/// so the page scan still admits a pageview only when the JSON value is a
/// string.
fn page_base(
    endpoints: &[Endpoint],
    input_cap: &str,
    parameters: &mut Vec<(String, Parameter)>,
) -> String {
    let capped = format!("substr(page_path, 1, {input_cap})");
    if endpoints.is_empty() {
        return capped;
    }
    let branches = endpoints
        .iter()
        .map(|endpoint| {
            format!(
                "match({capped}, {}), {}",
                bind(parameters, Parameter::String(endpoint.regex.clone())),
                bind(parameters, Parameter::String(endpoint.pattern.clone())),
            )
        })
        .collect::<Vec<_>>();
    format!("ifNull(multiIf({}, NULL), {capped})", branches.join(", "))
}

/// The label the cleaning rules run over: the base capped at
/// `MAX_CLEANING_INPUT_BYTES`, then every rule in order, each over the whole
/// previous label. The cap is what bounds the chain's work per row; a longer
/// pageview fails the query at the guard in `compile_paths`.
fn page_label(
    base: &str,
    cleaning: &[PathCleaning],
    input_cap: &str,
    parameters: &mut Vec<(String, Parameter)>,
) -> String {
    if cleaning.is_empty() {
        return base.to_owned();
    }
    let mut label = format!("substr({base}, 1, {input_cap})");
    for rule in cleaning {
        let pattern = bind(parameters, Parameter::String(rule.pattern.clone()));
        let alias = bind(parameters, Parameter::String(rule.alias.clone()));
        label = format!("replaceRegexpAll({label}, {pattern}, {alias})");
    }
    label
}

fn compile_paths(
    insight: &Insight,
    paths: &Paths,
    context: CompileContext<'_>,
    identity: String,
    definitions: &Definitions,
    plan: &derived::DerivedPlan,
    read: &ReadPlan<'_>,
) -> Result<CompiledPaths, InsightError> {
    if insight.limit.is_some() {
        return Err(unsupported("top-N paths"));
    }
    let forward = matches!(paths.direction, PathDirection::Forward);
    let (anchor_point, stop_point) = if forward {
        (paths.start.as_ref(), paths.end.as_ref())
    } else {
        (paths.end.as_ref(), paths.start.as_ref())
    };
    let anchor_point = anchor_point.ok_or(InsightError::PathAnchor)?;
    let mut parameters = vec![(
        "project".to_owned(),
        Parameter::String(context.project_id.to_owned()),
    )];
    if matches!(insight.date_range, DateRange::Relative { .. }) {
        parameters.push((
            "timezone".to_owned(),
            Parameter::String(context.timezone.to_owned()),
        ));
    }
    let DateWindows { since, until, .. } =
        date_windows(&insight.date_range, context.now, false, &mut parameters)?;
    bind_sampling(&mut parameters, insight.sampling.as_ref());
    // Person filters read the unsampled leaf. The sample decision belongs to
    // the page scan: filtering the profile lookup by actor would drop a
    // session's middle actor before the completeness check saw it, and the
    // path would close across the gap.
    // The audience (bots, test accounts) joins the same filter expression:
    // in a sampled path both ride the post-completeness match column, never
    // the scan's WHERE, so a dropped actor's steps still reach the window.
    let filters = predicates(&insight.filters, &identity, None, read, &mut parameters)?;
    let audience = audience(
        insight,
        context.test_account_filters,
        &identity,
        None,
        read,
        &mut parameters,
    )?;
    let filters = format!("{filters}{audience}");
    let source = plan.source(&identity, &mut parameters, None, read)?;
    let endpoints = applied_endpoints(paths, definitions)?;
    let label_cap = bind(&mut parameters, Parameter::UInt64(MAX_CLEANING_INPUT_BYTES));
    let base = page_base(&endpoints, &label_cap, &mut parameters);
    let label = page_label("page_base", &paths.cleaning, &label_cap, &mut parameters);
    let steps_cap = bind(&mut parameters, Parameter::UInt64(MAX_PATH_SESSION_STEPS));
    let anchor = point_predicate(anchor_point, definitions, &mut parameters)?;
    let has_stop = stop_point.is_some();
    let stop_flag = match stop_point {
        Some(point) => format!(
            "if({}, 1, 0)",
            point_predicate(point, definitions, &mut parameters)?
        ),
        None => "0".to_owned(),
    };
    let max = bind(&mut parameters, Parameter::UInt32(paths.max_steps));
    let budget = bind(&mut parameters, Parameter::UInt64(MAX_PATH_LABEL_BYTES));

    // A step label is bounded, and the bound is judged per row in the scan, so
    // no window stage ever holds an unbounded label: an over-long `$pathname`
    // or event name rides them as an empty label beside its flag. The flag
    // travels to the row that would expose the label, and only a step the
    // requested path actually carries fails the query, so stored data an
    // analysis never selects — another session, a step past `max_steps`, a
    // session with no anchor — cannot make it fail.
    let label_ok = format!("if(event = '$pageview', length(page_path) <= {label_cap} AND length(page_base) <= {label_cap}, length(event) <= {label_cap})");
    // A session is one sequence. The sample keeps or drops whole actors, so a
    // session that also holds a dropped actor would lose that actor's steps and
    // the path would close across the gap. The page scan marks the source the
    // query already reads, derived properties included, so every row carries
    // its decision and the scan stays one. A window over that scan flags a
    // session any dropped actor touches, and the steps keep the rest. An exact
    // query samples nothing, so it compares nothing.
    let sampled = crate::SamplingEstimate::from_request(insight.sampling.as_ref()).is_some();
    let (scan, decision) = if sampled {
        (
            crate::source::Source::marked(source, &identity),
            ", kept",
        )
    } else {
        (source, "")
    };
    let counted = if sampled {
        "min(kept) OVER (PARTITION BY session_id) AS session_kept, "
    } else {
        ""
    };
    // The insight filters are data in a sampled path, not a WHERE clause:
    // the completeness window has to see every step row of the session —
    // including rows of an actor a person filter would remove — or a mixed
    // session looks complete and its path closes across the dropped actor's
    // steps. The predicate keeps its own unsampled profile leaf; only its
    // placement moves. An exact query has no completeness window, so its
    // filters stay in the scan's WHERE and its statement is unchanged.
    let (scan_filters, filter_column, filter_projection) = if sampled {
        let predicate = filters
            .strip_prefix(" AND ")
            .map(str::to_owned)
            .unwrap_or_else(|| "1".to_owned());
        (
            String::new(),
            format!(", ({predicate}) AS filter_match"),
            ", filter_match".to_owned(),
        )
    } else {
        (filters, String::new(), String::new())
    };
    // The scan is ranked and capped before the completeness window. The rank
    // is a streaming `row_number` over the scan's sort, and the cap fails the
    // query past 1000 steps, so every window above it holds at most 1000 rows
    // of a session. The cap also sits below the completeness decision on
    // purpose: a dropped actor's steps must reach that decision, and a
    // session longer than the cap fails loudly there instead of being
    // discarded by it.
    // The page path is the JSON extraction, not the stored `prop_pathname`
    // column. A restricted reader is granted the canonical projection and its
    // sanitizer columns, never a `prop_*` alias, and the same compiled
    // statement runs as that reader, so naming the column fails every Paths
    // job for one. The stored `''` is not presence either, and the admission
    // below already requires the JSON value to be a string; admitted rows
    // read the same text from either place.
    let pathname_key = bind(&mut parameters, Parameter::String("$pathname".to_owned()));
    let page_path = format!("JSONExtractString(properties, {pathname_key})");
    // The scan reads the raw values and decides the anchor, the stop and the
    // label bound there, where the raw text is still present; the projection
    // above it keeps only what the window stages need, so the raw path, the
    // substituted base and the event name never ride a window. An over-long
    // label still decides `anchor_flag` and `stop_flag` from its own value, so
    // a path that reaches it fails instead of quietly stepping over it.
    let scanned = format!("SELECT session_id, ts, uuid, event, {page_path} AS page_path, {base} AS page_base, if({anchor}, 1, 0) AS anchor_flag, {stop_flag} AS stop_flag, ({label_ok}) AS label_ok{decision}{filter_column} FROM {scan} WHERE ts >= {since} AND ts < {until} AND session_id != '' AND (event != '$pageview' OR JSONType(properties, '$pathname') = 'String'){scan_filters}");
    let extraction = format!("SELECT session_id, ts, uuid, anchor_flag, stop_flag, label_ok, if(label_ok, if(event = '$pageview', {label}, event), '') AS step_label{decision}{filter_projection} FROM (\n{scanned}\n)");
    let ranked = format!("SELECT session_id, ts, uuid, step_label, anchor_flag, stop_flag, label_ok{decision}{filter_projection}, row_number() OVER (PARTITION BY session_id ORDER BY ts, uuid) AS step_seq FROM ({extraction})");
    let cap = format!(" WHERE step_seq <= {steps_cap} OR throwIf(step_seq > {steps_cap}, 'a session has more than 1000 steps in the window; narrow the date range or add filters') = 1");
    let pages = if sampled {
        format!("SELECT session_id, ts, uuid, step_label, anchor_flag, stop_flag, label_ok{decision} FROM (SELECT {counted}session_id, ts, uuid, step_label, anchor_flag, stop_flag, label_ok, filter_match{decision} FROM ({ranked}){cap}) WHERE session_kept = 1 AND filter_match = 1")
    } else {
        format!("SELECT session_id, ts, uuid, step_label, anchor_flag, stop_flag, label_ok{decision} FROM ({ranked}){cap}")
    };
    // Consecutive equal labels become one run, and a run never mixes a valid
    // label with a blanked over-long one: `new_run` also starts where the flag
    // changes, so an over-long step past the requested window keeps its own
    // run and its flag never poisons the carried empty label before it.
    let sequenced = format!(
        "SELECT session_id, ts, uuid, step_label, anchor_flag, stop_flag, label_ok, if(seq = 1 OR step_label != previous_label OR label_ok != previous_label_ok, 1, 0) AS new_run FROM (SELECT session_id, ts, uuid, step_label, anchor_flag, stop_flag, label_ok, row_number() OVER (PARTITION BY session_id ORDER BY ts, uuid) AS seq, lagInFrame(step_label, 1, '') OVER (PARTITION BY session_id ORDER BY ts, uuid ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS previous_label, lagInFrame(label_ok, 1, true) OVER (PARTITION BY session_id ORDER BY ts, uuid ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS previous_label_ok FROM (\n{pages}\n))"
    );
    let numbered = format!(
        "SELECT session_id, step_label, anchor_flag, stop_flag, label_ok, sum(new_run) OVER (PARTITION BY session_id ORDER BY ts, uuid ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS run FROM (\n{sequenced}\n)"
    );
    let runs = format!(
        "SELECT session_id, run, any(step_label) AS run_label, max(anchor_flag) AS run_anchor, max(stop_flag) AS run_stop, min(label_ok) AS run_label_ok FROM (\n{numbered}\n) GROUP BY session_id, run"
    );
    // The anchor run is the first start match in path direction: the smallest
    // run going forward, the largest going in reverse. Zero means no match.
    let (pick, nearest) = if forward { ("min", ">") } else { ("max", "<") };
    let anchored = format!(
        "SELECT session_id, run, run_label, run_anchor, run_stop, run_label_ok, ifNull({pick}(if(run_anchor = 1, run, NULL)) OVER (PARTITION BY session_id), 0) AS anchor_run FROM (\n{runs}\n)"
    );
    // The stop run is the nearest stop match past the anchor in path direction,
    // or zero when there is none.
    let bounded = if has_stop {
        format!(
            "SELECT session_id, run, run_label, run_anchor, run_stop, run_label_ok, anchor_run, ifNull({pick}(if(run_stop = 1 AND run {nearest} anchor_run, run, NULL)) OVER (PARTITION BY session_id), 0) AS stop_run FROM (\n{anchored}\n)"
        )
    } else {
        anchored
    };
    let (position, reached, stop_clause) = match (forward, has_stop) {
        (true, true) => (
            "toInt64(run) - toInt64(anchor_run)",
            "run >= anchor_run",
            " AND (stop_run = 0 OR run <= stop_run)",
        ),
        (true, false) => ("toInt64(run) - toInt64(anchor_run)", "run >= anchor_run", ""),
        (false, true) => (
            "toInt64(anchor_run) - toInt64(run)",
            "run <= anchor_run",
            " AND (stop_run = 0 OR run >= stop_run)",
        ),
        (false, false) => ("toInt64(anchor_run) - toInt64(run)", "run <= anchor_run", ""),
    };
    let path = format!(
        "SELECT session_id, {position} AS pos, run_label AS label, run_label_ok AS label_ok FROM (\n{bounded}\n) WHERE anchor_run > 0 AND {reached}{stop_clause}"
    );
    // The next label within the path, null after its last position. The
    // path is contiguous per session, so a null next label is a drop-off.
    // Below `max_steps` each distinct next label is an edge and is counted
    // per label. At `max_steps` the next label only says whether the path
    // continues, so the position reports its drop-offs and its continuations
    // as two rows, each counted, and never one row per continuation. The
    // label guard is its own layer above the `max_steps` filter, so it sees
    // only the rows the result can expose and never depends on the engine
    // short-circuiting a conjunct.
    let linked = format!(
        "SELECT pos, label, label_ok, leadInFrame(toNullable(label), 1) OVER (PARTITION BY session_id ORDER BY pos ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS next_label FROM (\n{path}\n)"
    );
    let sql = format!(
        "WITH linked AS (\n{linked}\n), rows AS (SELECT toUInt32(pos) AS step_index, label, target, count() AS sessions FROM (SELECT pos, label, multiIf(pos < {max}, next_label, next_label IS NULL, NULL, '') AS target FROM (SELECT pos, label, label_ok, next_label FROM linked WHERE pos <= {max}) WHERE label_ok = true OR throwIf(label_ok = false, 'a path step label exceeds the 1024-byte limit; add filters') = 1) GROUP BY pos, label, target) SELECT step_index, label, target, sessions FROM (SELECT *, throwIf(sum(length(label) + coalesce(length(target), 0)) OVER (ORDER BY step_index, label, target ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) > {budget}, 'path result exceeds the label byte budget; lower max_steps or add filters') AS over_budget FROM rows) WHERE over_budget = 0 ORDER BY step_index, label, target"
    );
    Ok(CompiledPaths {
        sql,
        parameters,
        max_steps: paths.max_steps,
        sampling: crate::SamplingEstimate::from_request(insight.sampling.as_ref()),
        binding: read.binding(),
    })
}

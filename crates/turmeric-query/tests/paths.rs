//! Paths compilation and real-service acceptance (spec §11).
//!
//! Golden SQL pins the compiled statements. The real-ClickHouse fixtures are
//! deterministic sessions. Project A holds the base sessions (anchors, bounds,
//! collapse, filters, max-steps truncation), landing sessions (cleaning, a live
//! endpoint pattern, a tombstoned one) and a hostile-value session. Project B
//! shares session ids with A and holds its own endpoint rows, so any leak of
//! events or patterns across the project guard changes an exact count.
use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use turmeric_query::{
    CompileContext, Compiled, Definitions, Insight, InsightError, Parameter, PathEdge, PathNode,
    PathStep, PathsResult, ProjectReadCapability, QueryResult, References, ResultBudget, compile,
    compile_resolved, compile_with, is_result_too_large, mirror_reads, validate,
};

#[path = "support.rs"]
mod support;

const SINCE: &str = "2026-05-01T00:00:00Z";
const UNTIL: &str = "2026-05-02T00:00:00Z";
/// Provisioning revokes and regrants the shared read-only role, so the
/// real-service tests of this binary hold this lock for their whole body.
static SERVICES: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn context(project_id: &str) -> CompileContext<'_> {
    CompileContext {
        project_id,
        timezone: "Europe/Berlin",
        now: "2026-05-01T12:00:00Z".parse().unwrap(),
        test_account_filters: &[],
    }
}

/// A paths insight over the fixed window. `paths` is the `insight` object.
fn insight(paths: Value, filters: Value) -> Insight {
    serde_json::from_value(json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": SINCE, "until": UNTIL},
        "interval": "day",
        "filters": filters,
        "insight": paths,
    }))
    .unwrap()
}

fn forward(start: Value, max_steps: u32) -> Value {
    json!({"kind": "paths", "direction": "forward", "start": start, "max_steps": max_steps})
}

fn reverse(end: Value, max_steps: u32) -> Value {
    json!({"kind": "paths", "direction": "reverse", "end": end, "max_steps": max_steps})
}

fn url(path: &str) -> Value {
    json!({"source": "url", "path": path})
}

fn endpoint(pattern: &str) -> Value {
    json!({"source": "endpoint", "pattern": pattern})
}

/// Cleaning rules: merge `/user/<id>` into `/user/:id`, and rename the
/// `/orders/*` endpoint label to `/purchases/*`.
fn user_cleaning() -> Value {
    json!([
        {"pattern": "/user/([0-9]+)", "alias": "/user/:id"},
        {"pattern": "^/orders/", "alias": "/purchases/"},
    ])
}

fn node(index: u32, label: &str, sessions: u64, drop_off: u64) -> PathNode {
    PathNode {
        index,
        label: label.to_owned(),
        sessions,
        drop_off,
    }
}

fn step(index: u32, label: &str) -> PathStep {
    PathStep {
        index,
        label: label.to_owned(),
    }
}

fn edge(source: (u32, &str), target: (u32, &str), sessions: u64) -> PathEdge {
    PathEdge {
        source: step(source.0, source.1),
        target: step(target.0, target.1),
        sessions,
    }
}

fn golden(name: &str, actual: &str) {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden")
        .join(name);
    if std::env::var_os("UPDATE_GOLDEN").is_some() {
        std::fs::write(&path, format!("{actual}\n")).unwrap();
        return;
    }
    let expected = std::fs::read_to_string(&path).unwrap_or_default();
    assert_eq!(actual, expected.trim_end(), "{name}");
}

/// The error code of a document that fails validation, or `valid`.
fn code(paths: Value) -> &'static str {
    match validate(&insight(paths, json!([]))) {
        Err(error) => error.code(),
        Ok(()) => "valid",
    }
}

fn landing_definitions() -> Definitions {
    Definitions::default()
        .with_endpoint_pattern("/orders/*", false)
        .with_endpoint_pattern("/old/*", true)
}

fn landing_paths() -> Value {
    let mut paths = forward(url("/landing"), 2);
    paths["cleaning"] = user_cleaning();
    paths["endpoint_patterns"] = json!(["/orders/*", "/old/*", "/inline/*"]);
    paths
}

// ---------------------------------------------------------------------------
// Compilation without a service
// ---------------------------------------------------------------------------

#[test]
fn golden_forward_and_reverse_sql() {
    let forward_compiled = compile_with(
        &insight(landing_paths(), json!([])),
        context("project-a"),
        &landing_definitions(),
    )
    .unwrap();
    golden("paths-forward.sql", forward_compiled.sql());

    let mut reversed = reverse(url("/checkout"), 3);
    reversed["cleaning"] = user_cleaning();
    let reverse_compiled = compile(&insight(reversed, json!([])), context("project-a")).unwrap();
    golden("paths-reverse.sql", reverse_compiled.sql());
}

#[test]
fn structural_project_guards_and_no_raw_values() {
    let mut paths = landing_paths();
    paths["cleaning"] = json!([
        {"pattern": "/o'brien", "alias": "/x"},
        {"pattern": "/user/([0-9]+)", "alias": "/user/:id"},
    ]);
    let input = insight(
        paths,
        json!([{"source": "person", "key": "plan", "operator": "is", "values": [{"type": "string", "value": "paid's"}]}]),
    );
    let compiled = compile_with(&input, context("project-a"), &landing_definitions()).unwrap();
    let sql = compiled.sql();
    let guarded = "SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String}";
    // The page stage reads events once; the person filter reads them again.
    assert_eq!(sql.matches(guarded).count(), 2, "{sql}");
    for (offset, _) in sql.match_indices("FROM ") {
        let rest = &sql[offset + "FROM ".len()..];
        assert!(
            rest.starts_with('(')
                || rest.starts_with("turmeric.events WHERE project_id")
                || rest.starts_with("linked ")
                || rest.starts_with("rows"),
            "{sql}"
        );
    }
    // The page path is the JSON extraction of the bound key. The stored
    // column is granted to no restricted reader, so the statement never names
    // it; the leaf still projects it for the other kinds.
    // Definitions are read by resolution, never inside the statement.
    assert!(sql.contains("JSONExtractString(properties, {p"), "{sql}");
    assert!(!sql.contains("prop_pathname AS page_path"), "{sql}");
    assert!(
        compiled
            .parameters()
            .iter()
            .any(|(_, parameter)| { parameter == &Parameter::String("$pathname".to_owned()) }),
        "the pathname key is bound"
    );
    assert!(!sql.contains("endpoint_patterns"), "{sql}");
    for value in [
        "/o'brien",
        "paid's",
        "/user/([0-9]+)",
        "/user/:id",
        "/orders/*",
        "/landing",
    ] {
        assert!(!sql.contains(value), "{value} entered the SQL text");
        assert!(
            compiled
                .parameters()
                .iter()
                .any(|(_, parameter)| parameter == &Parameter::String(value.to_owned())),
            "{value} is not bound"
        );
    }
}

#[test]
fn endpoint_mirror_read_covers_saved_patterns_and_listed_names() {
    // A Paths insight reads the project's saved patterns even when it lists
    // none. The project and every listed name are bound, never written into
    // the statement text, and the read is guarded by the project.
    let unlisted =
        References::of_insight(&insight(forward(url("/landing"), 2), json!([])), &[]).unwrap();
    let read = mirror_reads(&unlisted, "project-a")
        .into_iter()
        .find(|read| read.table == "endpoint_patterns")
        .expect("endpoint read");
    assert!(
        read.sql.contains("project_id = {project:String}"),
        "{}",
        read.sql
    );
    assert!(
        read.parameters
            .iter()
            .any(|(name, value)| name == "project"
                && value == &Parameter::String("project-a".into()))
    );

    let references = References::of_insight(&insight(landing_paths(), json!([])), &[]).unwrap();
    let read = mirror_reads(&references, "project-a")
        .into_iter()
        .find(|read| read.table == "endpoint_patterns")
        .expect("endpoint read");
    for pattern in ["/orders/*", "/old/*", "/inline/*"] {
        assert!(
            read.parameters
                .iter()
                .any(|(_, value)| value == &Parameter::String(pattern.into())),
            "{pattern} is not collected"
        );
        assert!(
            !read.sql.contains(pattern),
            "{pattern} entered the SQL text"
        );
    }
    assert!(!read.sql.contains("project-a"));
}

#[test]
fn live_saved_patterns_apply_unlisted_and_tombstones_do_not() {
    // A live saved pattern applies to every pageview whether or not the insight
    // lists it, and a tombstoned one applies to none.
    let unlisted = compile_with(
        &insight(forward(url("/landing"), 2), json!([])),
        context("project-a"),
        &landing_definitions(),
    )
    .unwrap();
    let bound = |value: &str| {
        unlisted
            .parameters()
            .iter()
            .any(|(_, parameter)| parameter == &Parameter::String(value.into()))
    };
    assert!(
        bound("/orders/*"),
        "a live saved pattern must apply unlisted"
    );
    assert!(!bound("/old/*"), "a tombstoned pattern must not apply");
}

#[test]
fn saved_names_apply_without_a_leading_slash_and_listed_or_anchor_names_must_have_one() {
    // A saved name applies as its own text, leading slash or not, so a stored
    // name never makes an unrelated query fail.
    let saved = Definitions::default().with_endpoint_pattern("checkout-api", false);
    let applied = compile_with(
        &insight(forward(url("/"), 2), json!([])),
        context("project-a"),
        &saved,
    )
    .unwrap();
    assert!(
        applied
            .parameters()
            .iter()
            .any(|(_, parameter)| parameter == &Parameter::String("checkout-api".into())),
        "a saved name applies unlisted"
    );
    // A name the insight lists, or anchors on, must be an absolute path.
    let mut listed = forward(url("/"), 2);
    listed["endpoint_patterns"] = json!(["checkout-api"]);
    assert!(matches!(
        compile_with(&insight(listed, json!([])), context("project-a"), &saved),
        Err(InsightError::InvalidDefinition { name, .. }) if name == "checkout-api"
    ));
    assert!(matches!(
        compile_with(
            &insight(forward(endpoint("checkout-api"), 2), json!([])),
            context("project-a"),
            &saved,
        ),
        Err(InsightError::InvalidDefinition { name, .. }) if name == "checkout-api"
    ));
}

#[test]
fn a_saved_endpoint_name_past_the_byte_cap_is_refused() {
    // A saved name becomes a RE2 `match` in every later Paths query, so a name
    // past the cap is refused by name rather than compiled.
    let over = "a".repeat(turmeric_protocol::MAX_ENDPOINT_PATTERN_BYTES + 1);
    let saved = Definitions::default().with_endpoint_pattern(&over, false);
    assert!(matches!(
        compile_with(
            &insight(forward(url("/"), 2), json!([])),
            context("project-a"),
            &saved,
        ),
        Err(InsightError::InvalidDefinition { name, .. }) if name == over
    ));
    let at_cap = "b".repeat(turmeric_protocol::MAX_ENDPOINT_PATTERN_BYTES);
    let capped = Definitions::default().with_endpoint_pattern(&at_cap, false);
    assert!(
        compile_with(
            &insight(forward(url("/"), 2), json!([])),
            context("project-a"),
            &capped,
        )
        .is_ok(),
        "a name at the cap compiles"
    );
}

#[test]
fn saved_patterns_are_capped_at_the_project_limit() {
    // Every path applies every saved pattern, so a project over the cap is
    // refused rather than compiled into an unbounded statement.
    let saved = |count: usize| {
        (0..count).fold(Definitions::default(), |definitions, index| {
            definitions.with_endpoint_pattern(format!("/saved/{index}"), false)
        })
    };
    assert!(
        compile_with(
            &insight(forward(url("/"), 2), json!([])),
            context("project-a"),
            &saved(32),
        )
        .is_ok()
    );
    assert!(matches!(
        compile_with(
            &insight(forward(url("/"), 2), json!([])),
            context("project-a"),
            &saved(33),
        ),
        Err(InsightError::SavedPatternLimit { found: 33, max: 32 })
    ));
}

#[test]
fn unsupported_options_fail_explicitly() {
    let feature = |document: Value| -> String {
        let input: Insight = serde_json::from_value(document).unwrap();
        match compile(&input, context("project-a")) {
            Err(InsightError::Unsupported { feature }) => feature,
            other => panic!("expected Unsupported, got {other:?}"),
        }
    };
    let base = || {
        json!({
            "version": 1,
            "date_range": {"type": "absolute", "since": SINCE, "until": UNTIL},
            "interval": "day",
            "insight": forward(url("/"), 2),
        })
    };
    let mut limited = base();
    limited["limit"] = json!({"n": 3, "other": "other"});
    assert_eq!(feature(limited), "top-N paths");
    let mut bots = base();
    bots["bots"] = json!("exclude");
    compile(&serde_json::from_value(bots).unwrap(), context("project-a")).unwrap();
    let mut accounts = base();
    accounts["filter_test_accounts"] = json!(true);
    compile(
        &serde_json::from_value(accounts).unwrap(),
        context("project-a"),
    )
    .unwrap();
    let mut exact = base();
    exact["sampling"] = json!({"factor": 1});
    compile(
        &serde_json::from_value(exact).unwrap(),
        context("project-a"),
    )
    .unwrap();
}

#[test]
fn definition_errors_are_typed() {
    let listed = |pattern: &str| {
        let mut paths = forward(url("/"), 2);
        paths["endpoint_patterns"] = json!([pattern]);
        insight(paths, json!([]))
    };
    // An inline pattern is text, not a saved definition: it applies with no
    // mirror row at all.
    let inline = compile_with(
        &listed("/nope/*"),
        context("project-a"),
        Definitions::none(),
    )
    .unwrap();
    assert!(
        inline
            .parameters()
            .iter()
            .any(|(_, parameter)| parameter == &Parameter::String("/nope/*".into())),
        "an inline pattern applies without a saved row"
    );
    // A tombstoned latest version retires a listed name: it applies nothing
    // and is not an error.
    let retired = compile_with(
        &listed("/old/*"),
        context("project-a"),
        &landing_definitions(),
    )
    .unwrap();
    assert!(
        !retired
            .parameters()
            .iter()
            .any(|(_, parameter)| parameter == &Parameter::String("/old/*".into())),
        "a tombstoned pattern must not be applied"
    );
    // A pattern that is not an absolute path can never match a pathname.
    assert!(matches!(
        compile_with(
            &listed("checkout-api"),
            context("project-a"),
            Definitions::none()
        ),
        Err(InsightError::InvalidDefinition { .. })
    ));
    // An anchor is required, so a tombstoned anchor is a deleted definition.
    let mut anchored = forward(endpoint("/old/*"), 2);
    anchored["endpoint_patterns"] = json!([]);
    assert!(matches!(
        compile_with(
            &insight(anchored, json!([])),
            context("project-a"),
            &landing_definitions(),
        ),
        Err(InsightError::DeletedDefinition { name, .. }) if name == "/old/*"
    ));
    // `virtual:` is a valid stored event name, so it anchors a path; the
    // prefix only names a virtual-event definition when the point type says
    // so, and a path point has no virtual-event variant.
    let reserved = forward(json!({"source": "event", "name": "virtual:saved"}), 2);
    assert_eq!(code(reserved), "valid");
    // A point longer than a stored step label can be matches nothing, so it
    // is refused rather than compiling an anchor that silently selects no
    // session.
    let long = "x".repeat(turmeric_protocol::MAX_PATH_LABEL_BYTES + 1);
    assert_eq!(
        code(forward(json!({"source": "event", "name": &long}), 2)),
        "path-point-label"
    );
    assert_eq!(code(forward(url(&long), 2)), "path-point-label");
    assert_eq!(
        code(reverse(json!({"source": "event", "name": &long}), 2)),
        "path-point-label"
    );
}

/// Cleaning patterns the validator accepts. Each must compile in ClickHouse's RE2;
/// the live test below runs them through the real query path.
const RE2_ACCEPTED: &[&str] = &[
    r"/user/([0-9]+)",
    r"(?i)/USER/(\d+)",
    r"/user/(?P<id>[^/]+)",
    r"(?<name>[a-z]+)",
    r"(?U)/a/(.+?)$",
    r"(?m)^/a$",
    r"(?s)a.b",
    r"x\/y",
    r"\x41\x{42}",
    r"[[:alpha:]]+",
    r"\b\w+\b",
    r"\A/a\z",
    r"a*?b+c??",
    r"(a{10}){100}",
    r"a{1000}",
    r"/user/[0-9]{1,6}",
    r"(?P<a_b1>x)",
    r"a{0}",
    r"a{1,}",
    r"a{2}?",
];

#[test]
fn validation_bounds_steps_rules_and_regexes_as_re2() {
    let mut paths = forward(url("/"), 2);
    assert_eq!(code(paths.clone()), "valid");
    for steps in [0, 21] {
        paths["max_steps"] = json!(steps);
        assert_eq!(code(paths.clone()), "path-steps", "max_steps {steps}");
    }
    paths["max_steps"] = json!(20);
    assert_eq!(code(paths.clone()), "valid");

    let rule = |pattern: &str, alias: &str| {
        let mut paths = forward(url("/"), 2);
        paths["cleaning"] = json!([{"pattern": pattern, "alias": alias}]);
        code(paths)
    };
    assert_eq!(rule("(", "x"), "path-pattern");
    assert_eq!(rule("", "x"), "path-pattern");
    assert_eq!(rule("(?=a)", "x"), "path-pattern", "lookahead");
    assert_eq!(rule("(a)\\1", "x"), "path-pattern", "backreference");
    assert_eq!(rule("a{1001}", "x"), "path-pattern", "repeat above RE2");
    assert_eq!(rule("a{1,1001}", "x"), "path-pattern", "repeat above RE2");
    assert_eq!(rule("a{1000}", "x"), "valid");
    assert_eq!(rule("/a", "x\\y"), "path-alias", "refused escape");
    // ClickHouse scans every byte: `\\1` names group 1 even after another
    // backslash, so a zero-capture pattern refuses it and a one-capture one
    // accepts it. A backslash pair before anything else is still refused.
    assert_eq!(rule("/a", "x\\\\y"), "path-alias", "pair before a letter");
    assert_eq!(
        rule("/a", "\\\\1"),
        "path-alias-group",
        "pair before a group"
    );
    assert_eq!(
        rule("(a)", "\\\\1"),
        "valid",
        "pair before a group it defines"
    );
    assert_eq!(rule("/a", "\\\\0"), "valid", "pair before the whole match");
    assert_eq!(rule("/a", "\\1"), "path-alias-group");
    for pattern in [
        r"(?x) /user/ ([0-9]+)",
        r"(?u)a",
        r"(?R)a",
        r"/user/\u0031",
        r"/user/\U00000031",
        r"a\<",
        r"a\>",
        r"a\b{start}",
        r"\pL",
        r"\p{Greek}",
        r"[a&&b]",
        r"[a--b]",
        r"[a[b]]",
        r"a**",
        r"a{2}{3}",
        r"(a{11}){91}",
        r"(a{100}){100}",
        r"\Q.\E",
        r"/user/[0-9]{1, 6}",
        r"/user/[0-9]{ 3 }",
        r"(?P<a.b>a)",
        r"(?<a[b]>a)",
        r"a++",
        r"a*+",
        r"a?+",
        r"a{2}+",
        r"a{01}",
        r"a{00}",
        r"a{1,06}",
        r"a{01,6}",
    ] {
        assert_eq!(rule(pattern, "x"), "path-pattern", "{pattern}");
    }
    for pattern in RE2_ACCEPTED {
        assert_eq!(rule(pattern, "x"), "valid", "{pattern}");
    }
    assert_eq!(rule("(?P<id>a)", "\\1"), "valid", "named group");
    assert_eq!(rule("(a)[(]", "\\2"), "path-alias-group", "bracket paren");

    let many = |field: &str| {
        let mut paths = forward(url("/"), 2);
        paths[field] = if field == "cleaning" {
            json!(vec![json!({"pattern": "/a", "alias": "x"}); 33])
        } else {
            json!(vec!["/a/*"; 33])
        };
        code(paths)
    };
    assert_eq!(many("cleaning"), "path-rules");
    assert_eq!(many("endpoint_patterns"), "path-rules");

    // A cleaning chain multiplies a page label by its rules' growth factors: the
    // alias length (at least one) for a pattern that cannot match empty, and
    // twice the alias length plus one for one that can (its literal output is
    // written at both gaps around a one-byte label). A product above the limit
    // is refused.
    // The minimum match length is RE2's, so `\s` is the six ASCII whitespace
    // bytes: Rust's Unicode `\s` would call the negated class below a four-byte
    // match and accept six rules whose product RE2 multiplies by 4^6.
    let chain = |rules: Value| {
        let mut paths = forward(url("/"), 2);
        paths["cleaning"] = rules;
        code(paths)
    };
    let dot = |alias: &str| json!({"pattern": ".", "alias": alias});
    let empty_match = |alias: &str| json!({"pattern": "x*", "alias": alias});
    let whole = |refs: usize| json!({"pattern": "(.*)", "alias": "\\0".repeat(refs)});
    let vertical_tab = "\u{000B}".repeat(4);
    let re2_space =
        |alias: &str| json!({"pattern": "[^\\x00-\\x0A\\x0C-\\xFF\\s]", "alias": alias});
    assert_eq!(chain(json!([dot(&"A".repeat(63))])), "valid");
    assert_eq!(chain(json!([dot(&"A".repeat(64))])), "path-expansion");
    assert_eq!(chain(json!([dot(&"A".repeat(1024))])), "path-expansion");
    assert_eq!(chain(json!(vec![empty_match("A"); 3])), "valid");
    assert_eq!(chain(json!(vec![empty_match("A"); 4])), "path-expansion");
    // The reviewer's trigger: the alias is 63 literal bytes and a whole-match
    // reference, so an empty-capable pattern writes 64 bytes at each of the two
    // gaps around a one-byte label (127 bytes), not 64 in total.
    let wide_empty = json!({"pattern": "a*", "alias": format!("{}\\0", "A".repeat(63))});
    assert_eq!(chain(json!([wide_empty])), "path-expansion");
    assert_eq!(
        chain(json!([{"pattern": "a*", "alias": format!("{}\\0", "A".repeat(31))}])),
        "valid",
        "two gaps of 31 literal bytes plus the reference is the 64-fold cap"
    );
    assert_eq!(
        chain(json!([{"pattern": "a*", "alias": format!("{}\\0", "A".repeat(32))}])),
        "path-expansion",
        "32 literal bytes per gap is 66-fold"
    );
    assert_eq!(chain(json!([whole(4), whole(4)])), "valid");
    assert_eq!(chain(json!([whole(32), whole(33)])), "path-expansion");
    assert_eq!(
        chain(json!(vec![re2_space(&vertical_tab); 6])),
        "path-expansion",
        "RE2's ASCII whitespace makes each rule quadruple the label"
    );
    // `\b` and `\B` match the empty string, so a run of them before one byte
    // still matches one byte. Counting an assertion as a byte would let six
    // rules of this shape through the 64-fold cap while each quadruples.
    let boundary = |alias: &str| json!({"pattern": "(?:\\b|\\B){4}.", "alias": alias});
    assert_eq!(
        chain(json!(vec![boundary("aaaa"); 6])),
        "path-expansion",
        "a zero-width assertion consumes no bytes"
    );
    // The replacement emitter reads `\\` as an escaped backslash, not a
    // reference: the alias is three literal bytes per gap even though the
    // validity scanner still names group 0 after the second backslash.
    let escaped = json!({"pattern": "x*", "alias": "\\\\0"});
    assert_eq!(
        chain(json!([escaped.clone()])),
        "valid",
        "one escaped-backslash rule stays inside the bound"
    );
    assert_eq!(
        chain(json!([escaped.clone(), escaped.clone()])),
        "valid",
        "two escaped-backslash rules multiply to 49"
    );
    assert_eq!(
        chain(json!(vec![escaped; 3])),
        "path-expansion",
        "three escaped-backslash aliases multiply to 343"
    );
    assert_eq!(
        chain(json!([
            {"pattern": "/user/([^/]+)", "alias": "/user/:id"},
            {"pattern": "/order/([^/]+)/item/([^/]+)", "alias": "/order/:id/item/:id"}
        ])),
        "valid",
        "the documented cleaning example stays inside the bound"
    );
}

#[test]
fn a_sampled_path_keeps_its_derived_filter_and_reads_the_window_once() {
    // A derived event filter names `derived_properties`, which only the
    // derived source produces. Sampling marks that source; it must not
    // replace it, and the marked scan is still read once.
    let rule = Definitions::default()
        .with(
            "plan",
            serde_json::from_value(
                json!({"expression":{"op":"literal","value":{"type":"string","value":"paid"}}}),
            )
            .unwrap(),
        )
        .unwrap();
    let mut sampled = insight(
        forward(url("/"), 2),
        json!([{"source": "event", "key": "derived:plan", "operator": "is_set"}]),
    );
    sampled.sampling = Some(turmeric_query::Sampling { factor: 0.5 });
    let compiled = compile_with(&sampled, context("project-a"), &rule).unwrap();
    let sql = compiled.sql();
    assert!(
        sql.contains("derived_properties"),
        "the derived column survives sampling"
    );
    assert!(
        sql.contains("AS filter_match"),
        "a sampled path computes its insight filters as data in the scan"
    );
    assert!(
        sql.contains("WHERE session_kept = 1 AND filter_match = 1"),
        "the completeness window decides before any filter is applied"
    );
    assert_eq!(
        sql.matches("FROM turmeric.events").count(),
        1,
        "a sampled path reads the event window once"
    );
    let mut person = insight(
        forward(url("/"), 2),
        json!([{"source": "person", "key": "plan", "operator": "is_set"}]),
    );
    person.sampling = Some(turmeric_query::Sampling { factor: 0.5 });
    let person_sql = compile_with(&person, context("project-a"), &Definitions::default()).unwrap();
    assert_eq!(
        person_sql.sql().matches("FROM turmeric.events").count(),
        2,
        "the person profile is its own read, and the page scan stays one"
    );
}

#[tokio::test]
async fn validated_cleaning_patterns_run_in_clickhouse_re2() {
    let clickhouse_url = match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(value) => value,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("ClickHouse required")
        }
        Err(_) => return,
    };
    let _services = SERVICES.lock().await;
    let admin = turmeric_store::client(&clickhouse_url, "default", "");
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&admin, &control).await.unwrap();
    let (project, reader) = provision(&admin, &clickhouse_url, "paths-re2").await;
    let rows = vec![
        page(&project, "re2", 1, "/", 0),
        page(&project, "re2", 2, "/user/12", 10),
    ];
    seed(&admin, &rows).await;
    for pattern in RE2_ACCEPTED {
        let mut paths = forward(url("/"), 2);
        paths["cleaning"] = json!([{"pattern": pattern, "alias": "x"}]);
        let input = insight(paths, json!([]));
        let compiled = compile_resolved(&reader, &input, context(&project))
            .await
            .unwrap_or_else(|error| panic!("{pattern}: {error:?}"));
        compiled
            .execute(&reader)
            .await
            .unwrap_or_else(|error| panic!("{pattern}: {error:?}"));
    }
}

// ---------------------------------------------------------------------------
// Real ClickHouse
// ---------------------------------------------------------------------------

#[derive(clickhouse::Row, serde::Serialize)]
struct Seed {
    project_id: String,
    #[serde(with = "clickhouse::serde::uuid")]
    uuid: uuid::Uuid,
    event: String,
    distinct_id: String,
    session_id: String,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    ts: DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    client_ts: DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    sent_at: DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    received_at: DateTime<Utc>,
    properties: String,
    person_properties: String,
    groups: BTreeMap<String, String>,
    release: String,
    trace_id: String,
    span_id: String,
    batch_id: String,
    #[serde(with = "clickhouse::serde::chrono::datetime")]
    expire_at: DateTime<Utc>,
}

/// One endpoint pattern row. Latest version wins under `FINAL`.
#[derive(clickhouse::Row, serde::Serialize)]
struct EndpointRow {
    project_id: String,
    pattern: String,
    version: u64,
    deleted: u8,
    #[serde(with = "clickhouse::serde::chrono::datetime64::micros")]
    updated_at: DateTime<Utc>,
}

fn at(offset: i64) -> DateTime<Utc> {
    "2026-05-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap() + chrono::Duration::seconds(offset)
}

fn event(
    project: &str,
    session: &str,
    uuid: u128,
    name: &str,
    offset: i64,
    properties: Value,
) -> Seed {
    Seed {
        project_id: project.to_owned(),
        uuid: uuid::Uuid::from_u128(uuid),
        event: name.to_owned(),
        distinct_id: format!("person-{session}"),
        session_id: session.to_owned(),
        ts: at(offset),
        client_ts: at(offset),
        sent_at: at(offset),
        received_at: at(offset),
        properties: properties.to_string(),
        person_properties: "{}".to_owned(),
        groups: BTreeMap::new(),
        release: String::new(),
        trace_id: String::new(),
        span_id: String::new(),
        batch_id: String::new(),
        expire_at: "2099-01-01T00:00:00Z".parse().unwrap(),
    }
}

fn page(project: &str, session: &str, uuid: u128, path: &str, offset: i64) -> Seed {
    event(
        project,
        session,
        uuid,
        "$pageview",
        offset,
        json!({"$pathname": path}),
    )
}

async fn seed(admin: &clickhouse::Client, rows: &[Seed]) {
    let mut insert = admin
        .insert_unescaped::<Seed>("turmeric.events")
        .await
        .unwrap();
    for row in rows {
        insert.write(row).await.unwrap();
    }
    insert.end().await.unwrap();
}

async fn seed_endpoints(admin: &clickhouse::Client, rows: &[EndpointRow]) {
    let mut insert = admin
        .insert_unescaped::<EndpointRow>("turmeric.endpoint_patterns")
        .await
        .unwrap();
    for row in rows {
        insert.write(row).await.unwrap();
    }
    insert.end().await.unwrap();
}

async fn provision(
    admin: &clickhouse::Client,
    url: &str,
    prefix: &str,
) -> (String, ProjectReadCapability) {
    let id = format!("{prefix}-{}", uuid::Uuid::new_v4().simple());
    provision_salt(admin, url, id).await
}

/// Provision a project whose `ch_project_id` is exactly `id`, so the sample
/// hash over that salt is fixed before the project exists.
async fn provision_salt(
    admin: &clickhouse::Client,
    url: &str,
    id: String,
) -> (String, ProjectReadCapability) {
    let project = turmeric_control::Project {
        id: uuid::Uuid::new_v4(),
        org_id: uuid::Uuid::new_v4(),
        slug: id.clone(),
        name: id.clone(),
        ch_project_id: id.clone(),
        version: 1,
        managed_by: None,
        created_at: Utc::now(),
    };
    let credentials = turmeric_chaccess::ensure_project(admin, &project)
        .await
        .unwrap();
    let reader = turmeric_store::client(url, &credentials.user, &credentials.password);
    let cap = ProjectReadCapability::new(reader, id.clone());
    (id, cap)
}

/// A `ch_project_id` whose sample hash keeps `alpha`, drops `beta`, and (when
/// `want_empty`) keeps the empty identity at `kept_slots`. One query evaluates
/// the same `cityHash64(project, actor)` decision the compiler binds over 512
/// candidates, so the choice does not depend on run luck; the caller still
/// asserts the membership it relies on.
async fn sampled_salt(admin: &clickhouse::Client, kept_slots: u64, want_empty: bool) -> String {
    #[derive(clickhouse::Row, serde::Deserialize)]
    struct Salt {
        candidate: String,
    }
    let empty = if want_empty {
        " AND cityHash64(candidate, '') % 1000000 < {sample_kept:UInt64}"
    } else {
        ""
    };
    let query = format!(
        "SELECT candidate FROM (SELECT concat('paths-sample-', {{run:String}}, '-', toString(number)) AS candidate FROM numbers(512)) WHERE cityHash64(candidate, 'alpha') % 1000000 < {{sample_kept:UInt64}} AND cityHash64(candidate, 'beta') % 1000000 >= {{sample_kept:UInt64}}{empty} LIMIT 1"
    );
    admin
        .query(&query)
        .with_setting("param_run", uuid::Uuid::new_v4().simple().to_string())
        .with_setting("param_sample_kept", kept_slots.to_string())
        .fetch_one::<Salt>()
        .await
        .expect("512 salt candidates keep alpha and drop beta")
        .candidate
}

async fn run(input: &Insight, project: &str, reader: &ProjectReadCapability) -> PathsResult {
    let compiled = compile_resolved(reader, input, context(project))
        .await
        .unwrap();
    paths_of(&compiled, reader).await
}

async fn paths_of(compiled: &Compiled, reader: &ProjectReadCapability) -> PathsResult {
    match compiled.execute(reader).await.unwrap() {
        QueryResult::Paths(result) => result,
        other => panic!("expected paths, got {other:?}"),
    }
}

/// Project A's base sessions. Each starts from `/` or `/about`, or from an
/// event, and every event in `a1` carries `plan: paid` for the filter case.
fn project_a_base(a: &str) -> Vec<Seed> {
    let paid = json!({"plan": "paid"});
    let with_path = |path: &str| {
        let mut properties = paid.clone();
        properties["$pathname"] = json!(path);
        properties
    };
    vec![
        event(a, "a1", 1, "$pageview", 0, with_path("/")),
        event(a, "a1", 2, "$pageview", 10, with_path("/")),
        event(a, "a1", 3, "$pageview", 20, with_path("/pricing")),
        event(a, "a1", 4, "$pageview", 30, with_path("/checkout")),
        event(a, "a1", 5, "purchase", 40, paid.clone()),
        page(a, "a2", 11, "/", 0),
        page(a, "a2", 12, "/blog", 10),
        page(a, "a2", 13, "/blog/post-1", 20),
        page(a, "a3", 21, "/pricing", 0),
        page(a, "a3", 22, "/", 10),
        page(a, "a3", 23, "/pricing", 20),
        page(a, "a4", 31, "/", 0),
        page(a, "a5", 41, "/about", 0),
        page(a, "a5", 42, "/", 10),
        page(a, "a5", 43, "/checkout", 20),
    ]
}

/// Project A's landing sessions: cleaning merges two user ids, endpoint
/// patterns collapse orders and an old section, and `c6` carries hostile text.
fn project_a_landing(a: &str) -> Vec<Seed> {
    let mut rows = Vec::new();
    for (session, base, second, last) in [
        ("l1", 100_u128, "/user/1", "/pricing"),
        ("l2", 110, "/user/2", "/pricing"),
        ("l3", 120, "/orders/10", "/checkout"),
        ("l4", 130, "/orders/11", "/checkout"),
        ("l5", 140, "/old/7", "/pricing"),
        ("l6", 150, "/inline/x", "/checkout"),
    ] {
        rows.push(page(a, session, base, "/landing", 0));
        rows.push(page(a, session, base + 1, second, 10));
        rows.push(page(a, session, base + 2, last, 20));
    }
    rows.push(page(a, "h6", 150, "/o'brien", 0));
    rows.push(page(a, "h6", 151, "/o'brien/x'--", 10));
    rows
}

#[tokio::test]
async fn real_clickhouse_paths_anchors_bounds_collapse_and_cleaning() {
    let clickhouse_url = match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(value) => value,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("ClickHouse required")
        }
        Err(_) => return,
    };
    let _services = SERVICES.lock().await;
    let admin = turmeric_store::client(&clickhouse_url, "default", "");
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&admin, &control).await.unwrap();
    let (a, reader_a) = provision(&admin, &clickhouse_url, "paths-a").await;
    let (b, reader_b) = provision(&admin, &clickhouse_url, "paths-b").await;

    let mut rows = project_a_base(&a);
    rows.extend(project_a_landing(&a));
    // Project B shares session ids and paths, and sees only its own rows.
    rows.extend([
        page(&b, "l1", 901, "/landing", 0),
        page(&b, "l1", 902, "/old/7", 10),
        page(&b, "l1", 903, "/pricing", 20),
        page(&b, "m1", 904, "/mstart", 0),
        page(&b, "m1", 905, "/orders/5", 10),
    ]);
    seed(&admin, &rows).await;
    // Project A: `/orders/*` is live; `/old/*` was live, then tombstoned.
    // Project B: `/old/*` is live, and `/orders/*` does not exist.
    seed_endpoints(
        &admin,
        &[
            EndpointRow {
                project_id: a.clone(),
                pattern: "/orders/*".into(),
                version: 1,
                updated_at: at(0),
                deleted: 0,
            },
            EndpointRow {
                project_id: a.clone(),
                pattern: "/old/*".into(),
                version: 1,
                updated_at: at(0),
                deleted: 0,
            },
            EndpointRow {
                project_id: a.clone(),
                pattern: "/old/*".into(),
                version: 2,
                updated_at: at(0),
                deleted: 1,
            },
            EndpointRow {
                project_id: b.clone(),
                pattern: "/old/*".into(),
                version: 1,
                updated_at: at(0),
                deleted: 0,
            },
        ],
    )
    .await;

    // Forward from `/`: duplicate `/` rows collapse into one run, and the
    // anchor is the first `/` of each session.
    let forward_two = insight(forward(url("/"), 2), json!([]));
    let expected = PathsResult {
        nodes: vec![
            node(0, "/", 5, 1),
            node(1, "/blog", 1, 0),
            node(1, "/checkout", 1, 1),
            node(1, "/pricing", 2, 1),
            node(2, "/blog/post-1", 1, 1),
            node(2, "/checkout", 1, 0),
        ],
        edges: vec![
            edge((0, "/"), (1, "/blog"), 1),
            edge((0, "/"), (1, "/checkout"), 1),
            edge((0, "/"), (1, "/pricing"), 2),
            edge((1, "/blog"), (2, "/blog/post-1"), 1),
            edge((1, "/pricing"), (2, "/checkout"), 1),
        ],
        sampling: None,
    };
    assert_eq!(run(&forward_two, &a, &reader_a).await, expected);

    // `max_steps` truncates: the continuation past position one is neither an
    // edge nor a drop-off, so one step gives only the first hop.
    let forward_one = insight(forward(url("/"), 1), json!([]));
    assert_eq!(
        run(&forward_one, &a, &reader_a).await,
        PathsResult {
            nodes: vec![
                node(0, "/", 5, 1),
                node(1, "/blog", 1, 0),
                node(1, "/checkout", 1, 1),
                node(1, "/pricing", 2, 1),
            ],
            edges: vec![
                edge((0, "/"), (1, "/blog"), 1),
                edge((0, "/"), (1, "/checkout"), 1),
                edge((0, "/"), (1, "/pricing"), 2),
            ],
            sampling: None,
        }
    );

    // A forward end point stops the path inclusively at its first match after
    // the anchor. Sessions without one run to their end.
    let mut bounded = forward(url("/"), 3);
    bounded["end"] = url("/checkout");
    assert_eq!(
        run(&insight(bounded, json!([])), &a, &reader_a).await,
        PathsResult {
            nodes: vec![
                node(0, "/", 5, 1),
                node(1, "/blog", 1, 0),
                node(1, "/checkout", 1, 1),
                node(1, "/pricing", 2, 1),
                node(2, "/blog/post-1", 1, 1),
                node(2, "/checkout", 1, 1),
            ],
            edges: vec![
                edge((0, "/"), (1, "/blog"), 1),
                edge((0, "/"), (1, "/checkout"), 1),
                edge((0, "/"), (1, "/pricing"), 2),
                edge((1, "/blog"), (2, "/blog/post-1"), 1),
                edge((1, "/pricing"), (2, "/checkout"), 1),
            ],
            sampling: None,
        }
    );

    // Reverse from `/checkout` reads backwards from its last match. The
    // purchase after it is never part of the path.
    // The project's live `/orders/*` applies to every path, listed or not, so the
    // two orders collapse into one label.
    let reverse_three = insight(reverse(url("/checkout"), 3), json!([]));
    assert_eq!(
        run(&reverse_three, &a, &reader_a).await,
        PathsResult {
            nodes: vec![
                node(0, "/checkout", 5, 0),
                node(1, "/", 1, 0),
                node(1, "/inline/x", 1, 0),
                node(1, "/orders/*", 2, 0),
                node(1, "/pricing", 1, 0),
                node(2, "/", 1, 1),
                node(2, "/about", 1, 1),
                node(2, "/landing", 3, 3),
            ],
            edges: vec![
                edge((0, "/checkout"), (1, "/"), 1),
                edge((0, "/checkout"), (1, "/inline/x"), 1),
                edge((0, "/checkout"), (1, "/orders/*"), 2),
                edge((0, "/checkout"), (1, "/pricing"), 1),
                edge((1, "/"), (2, "/about"), 1),
                edge((1, "/inline/x"), (2, "/landing"), 1),
                edge((1, "/orders/*"), (2, "/landing"), 2),
                edge((1, "/pricing"), (2, "/"), 1),
            ],
            sampling: None,
        }
    );

    // A reverse start point stops backwards at its nearest earlier match.
    let mut reverse_bounded = reverse(url("/checkout"), 3);
    reverse_bounded["start"] = url("/pricing");
    assert_eq!(
        run(&insight(reverse_bounded, json!([])), &a, &reader_a).await,
        PathsResult {
            nodes: vec![
                node(0, "/checkout", 5, 0),
                node(1, "/", 1, 0),
                node(1, "/inline/x", 1, 0),
                node(1, "/orders/*", 2, 0),
                node(1, "/pricing", 1, 1),
                node(2, "/about", 1, 1),
                node(2, "/landing", 3, 3),
            ],
            edges: vec![
                edge((0, "/checkout"), (1, "/"), 1),
                edge((0, "/checkout"), (1, "/inline/x"), 1),
                edge((0, "/checkout"), (1, "/orders/*"), 2),
                edge((0, "/checkout"), (1, "/pricing"), 1),
                edge((1, "/"), (2, "/about"), 1),
                edge((1, "/inline/x"), (2, "/landing"), 1),
                edge((1, "/orders/*"), (2, "/landing"), 2),
            ],
            sampling: None,
        }
    );

    // Person and event filters apply to the events the path reads. Only `a1`
    // carries `plan: paid`, so only its path remains.
    let filtered = insight(
        forward(url("/"), 2),
        json!([{"source": "event", "key": "plan", "operator": "is", "values": [{"type": "string", "value": "paid"}]}]),
    );
    assert_eq!(
        run(&filtered, &a, &reader_a).await,
        PathsResult {
            nodes: vec![
                node(0, "/", 1, 0),
                node(1, "/pricing", 1, 0),
                node(2, "/checkout", 1, 0),
            ],
            edges: vec![
                edge((0, "/"), (1, "/pricing"), 1),
                edge((1, "/pricing"), (2, "/checkout"), 1),
            ],
            sampling: None,
        }
    );

    // Cleaning merges `/user/1` and `/user/2`. The mirrored live `/orders/*`
    // collapses `/orders/10` and `/orders/11`, and cleaning then renames that
    // label. The tombstoned `/old/*` row is ignored, so `/old/7` stays a page
    // of its own, and `/inline/*` has no row at all and applies as its own
    // text.
    let landing = insight(landing_paths(), json!([]));
    let landing_expected = PathsResult {
        nodes: vec![
            node(0, "/landing", 6, 0),
            node(1, "/inline/*", 1, 0),
            node(1, "/old/7", 1, 0),
            node(1, "/purchases/*", 2, 0),
            node(1, "/user/:id", 2, 0),
            node(2, "/checkout", 3, 3),
            node(2, "/pricing", 3, 3),
        ],
        edges: vec![
            edge((0, "/landing"), (1, "/inline/*"), 1),
            edge((0, "/landing"), (1, "/old/7"), 1),
            edge((0, "/landing"), (1, "/purchases/*"), 2),
            edge((0, "/landing"), (1, "/user/:id"), 2),
            edge((1, "/inline/*"), (2, "/checkout"), 1),
            edge((1, "/old/7"), (2, "/pricing"), 1),
            edge((1, "/purchases/*"), (2, "/checkout"), 2),
            edge((1, "/user/:id"), (2, "/pricing"), 2),
        ],
        sampling: None,
    };
    assert_eq!(run(&landing, &a, &reader_a).await, landing_expected);

    // Unlisted, the project's saved patterns still apply: the live `/orders/*`
    // collapses both orders, the tombstoned `/old/*` does not, and `/inline/x`
    // has no saved row, so it stays as written.
    let unlisted = insight(forward(url("/landing"), 2), json!([]));
    assert_eq!(
        run(&unlisted, &a, &reader_a).await,
        PathsResult {
            nodes: vec![
                node(0, "/landing", 6, 0),
                node(1, "/inline/x", 1, 0),
                node(1, "/old/7", 1, 0),
                node(1, "/orders/*", 2, 0),
                node(1, "/user/1", 1, 0),
                node(1, "/user/2", 1, 0),
                node(2, "/checkout", 3, 3),
                node(2, "/pricing", 3, 3),
            ],
            edges: vec![
                edge((0, "/landing"), (1, "/inline/x"), 1),
                edge((0, "/landing"), (1, "/old/7"), 1),
                edge((0, "/landing"), (1, "/orders/*"), 2),
                edge((0, "/landing"), (1, "/user/1"), 1),
                edge((0, "/landing"), (1, "/user/2"), 1),
                edge((1, "/inline/x"), (2, "/checkout"), 1),
                edge((1, "/old/7"), (2, "/pricing"), 1),
                edge((1, "/orders/*"), (2, "/checkout"), 2),
                edge((1, "/user/1"), (2, "/pricing"), 1),
                edge((1, "/user/2"), (2, "/pricing"), 1),
            ],
            sampling: None,
        }
    );

    // The compiled statement for the resolved definitions returns the same
    // rows, so resolution is the only source of the patterns.
    let resolved = compile_resolved(&reader_a, &landing, context(&a))
        .await
        .unwrap();
    assert_eq!(paths_of(&resolved, &reader_a).await, landing_expected);

    // Hostile values are bound. A cleaning pattern with quotes merges the
    // hostile session's second path into its first, so the run collapses.
    let mut hostile = forward(url("/o'brien"), 1);
    hostile["cleaning"] = json!([{"pattern": "/o'brien(/.*)?$", "alias": "/o'brien"}]);
    let hostile_input = insight(hostile, json!([]));
    assert_eq!(
        run(&hostile_input, &a, &reader_a).await,
        PathsResult {
            nodes: vec![node(0, "/o'brien", 1, 1)],
            edges: vec![],
            sampling: None,
        }
    );

    // A session that never matches the anchor yields an empty result.
    assert_eq!(
        run(
            &insight(forward(url("/nowhere"), 2), json!([])),
            &a,
            &reader_a,
        )
        .await,
        PathsResult {
            nodes: vec![],
            edges: vec![],
            sampling: None,
        }
    );

    // A listed name with no row at all is its own text. A tombstoned anchor
    // is a deleted definition, and a name that exists only in project B is
    // unknown here.
    let mut inline = forward(url("/"), 2);
    inline["endpoint_patterns"] = json!(["/nope/*"]);
    compile_resolved(&reader_a, &insight(inline, json!([])), context(&a))
        .await
        .unwrap();
    let mut deleted_anchor = forward(endpoint("/old/*"), 2);
    deleted_anchor["endpoint_patterns"] = json!([]);
    assert!(matches!(
        compile_resolved(&reader_a, &insight(deleted_anchor, json!([])), context(&a)).await,
        Err(turmeric_query::ResolveError::Insight(
            InsightError::DeletedDefinition { name, .. }
        )) if name == "/old/*"
    ));
    let mut b_anchor = forward(endpoint("/orders/*"), 2);
    b_anchor["endpoint_patterns"] = json!([]);
    assert!(matches!(
        compile_resolved(&reader_b, &insight(b_anchor, json!([])), context(&b)).await,
        Err(turmeric_query::ResolveError::Insight(
            InsightError::UnknownDefinition { name, .. }
        )) if name == "/orders/*"
    ));

    // Project B sees only its own session and its own live `/old/*` row;
    // project A's rows do not change B's answer or the reverse.
    let mut b_paths = landing_paths();
    b_paths["endpoint_patterns"] = json!(["/old/*"]);
    assert_eq!(
        run(&insight(b_paths, json!([])), &b, &reader_b).await,
        PathsResult {
            nodes: vec![
                node(0, "/landing", 1, 0),
                node(1, "/old/*", 1, 0),
                node(2, "/pricing", 1, 1),
            ],
            edges: vec![
                edge((0, "/landing"), (1, "/old/*"), 1),
                edge((1, "/old/*"), (2, "/pricing"), 1),
            ],
            sampling: None,
        }
    );
    // A session of its own in project B: project A's live `/orders/*` does not
    // reach it, so its `/orders/5` stays as written.
    assert_eq!(
        run(
            &insight(forward(url("/mstart"), 1), json!([])),
            &b,
            &reader_b
        )
        .await,
        PathsResult {
            nodes: vec![node(0, "/mstart", 1, 0), node(1, "/orders/5", 1, 1)],
            edges: vec![edge((0, "/mstart"), (1, "/orders/5"), 1)],
            sampling: None,
        }
    );

    assert_eq!(run(&landing, &a, &reader_a).await, landing_expected);
}

/// Every event is a step, including the SDK's own `$` events, and an event
/// anchor matches one.
#[tokio::test]
async fn sdk_events_are_steps_and_can_anchor() {
    let clickhouse_url = match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(value) => value,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("ClickHouse required")
        }
        Err(_) => return,
    };
    let _services = SERVICES.lock().await;
    let admin = turmeric_store::client(&clickhouse_url, "default", "");
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&admin, &control).await.unwrap();
    let (project, reader) = provision(&admin, &clickhouse_url, "paths-sdk").await;
    let rows = vec![
        page(&project, "s1", 1, "/", 0),
        event(&project, "s1", 2, "$autocapture", 5, json!({})),
        event(&project, "s1", 3, "$pageleave", 9, json!({})),
        page(&project, "s1", 4, "/pricing", 10),
        event(&project, "s1", 5, "$pageleave", 19, json!({})),
        page(&project, "s1", 6, "/pricing", 20),
        page(&project, "s1", 7, "/checkout", 30),
    ];
    seed(&admin, &rows).await;

    // `$` events sit between the pages: `/` goes to `$autocapture`, not straight
    // to `/pricing`. The second `/pricing` is its own run, because `$pageleave`
    // separates the two pageviews.
    assert_eq!(
        run(&insight(forward(url("/"), 5), json!([])), &project, &reader).await,
        PathsResult {
            nodes: vec![
                node(0, "/", 1, 0),
                node(1, "$autocapture", 1, 0),
                node(2, "$pageleave", 1, 0),
                node(3, "/pricing", 1, 0),
                node(4, "$pageleave", 1, 0),
                node(5, "/pricing", 1, 0),
            ],
            edges: vec![
                edge((0, "/"), (1, "$autocapture"), 1),
                edge((1, "$autocapture"), (2, "$pageleave"), 1),
                edge((2, "$pageleave"), (3, "/pricing"), 1),
                edge((3, "/pricing"), (4, "$pageleave"), 1),
                edge((4, "$pageleave"), (5, "/pricing"), 1),
            ],
            sampling: None,
        }
    );

    // A `$` event anchors a path like any other event.
    assert_eq!(
        run(
            &insight(
                forward(json!({"source": "event", "name": "$autocapture"}), 2),
                json!([])
            ),
            &project,
            &reader,
        )
        .await,
        PathsResult {
            nodes: vec![
                node(0, "$autocapture", 1, 0),
                node(1, "$pageleave", 1, 0),
                node(2, "/pricing", 1, 0),
            ],
            edges: vec![
                edge((0, "$autocapture"), (1, "$pageleave"), 1),
                edge((1, "$pageleave"), (2, "/pricing"), 1),
            ],
            sampling: None,
        }
    );
}

/// Every session that reaches a node counts, including at `max_steps`, where
/// the continuation past the position is folded but never merges sessions.
#[tokio::test]
async fn continuations_at_max_steps_count_every_session() {
    let clickhouse_url = match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(value) => value,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("ClickHouse required")
        }
        Err(_) => return,
    };
    let _services = SERVICES.lock().await;
    let admin = turmeric_store::client(&clickhouse_url, "default", "");
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&admin, &control).await.unwrap();
    let (project, reader) = provision(&admin, &clickhouse_url, "paths-tail").await;
    let rows = vec![
        page(&project, "c1", 1, "/start", 0),
        page(&project, "c1", 2, "/shared", 10),
        page(&project, "c1", 3, "/tail-a", 20),
        page(&project, "c2", 4, "/start", 0),
        page(&project, "c2", 5, "/shared", 10),
        page(&project, "c2", 6, "/tail-b", 20),
        page(&project, "c3", 7, "/start", 0),
        page(&project, "c3", 8, "/shared", 10),
    ];
    seed(&admin, &rows).await;

    // Two sessions continue past `/shared` onto different tails and one ends
    // there: all three are in its count, only the ending one drops off, and no
    // tail label appears because `max_steps` is one.
    assert_eq!(
        run(
            &insight(forward(url("/start"), 1), json!([])),
            &project,
            &reader
        )
        .await,
        PathsResult {
            nodes: vec![node(0, "/start", 3, 0), node(1, "/shared", 3, 1),],
            edges: vec![edge((0, "/start"), (1, "/shared"), 3)],
            sampling: None,
        }
    );
}

#[tokio::test]
async fn label_budget_refuses_an_over_budget_result() {
    let clickhouse_url = match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(value) => value,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("ClickHouse required")
        }
        Err(_) => return,
    };
    let _services = SERVICES.lock().await;
    let admin = turmeric_store::client(&clickhouse_url, "default", "");
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&admin, &control).await.unwrap();
    let (project, reader) = provision(&admin, &clickhouse_url, "paths-budget").await;
    // Three hundred sessions each end on a distinct path of about 1 KB, so the
    // labels total about 300 KB, above the 256 KiB budget. The query must fail
    // with the budget error and must not return the rows.
    let mut rows = Vec::new();
    for index in 0..300_u128 {
        let session = format!("big{index}");
        let path = format!("/p/{index}/{}", "x".repeat(1000));
        rows.push(page(&project, &session, 10_000 + index * 2, "/start", 0));
        rows.push(page(&project, &session, 10_001 + index * 2, &path, 10));
    }
    seed(&admin, &rows).await;
    let compiled = compile_resolved(
        &reader,
        &insight(forward(url("/start"), 5), json!([])),
        context(&project),
    )
    .await
    .unwrap();
    let error = compiled
        .execute(&reader)
        .await
        .expect_err("an over-budget result must fail");
    assert!(
        error
            .to_string()
            .contains("path result exceeds the label byte budget"),
        "{error}"
    );
}

#[tokio::test]
async fn an_over_long_page_label_fails_before_cleaning() {
    let clickhouse_url = match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(value) => value,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("ClickHouse required")
        }
        Err(_) => return,
    };
    let _services = SERVICES.lock().await;
    let admin = turmeric_store::client(&clickhouse_url, "default", "");
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&admin, &control).await.unwrap();
    let (a, reader) = provision(&admin, &clickhouse_url, "paths-long").await;
    // A stored label past the cap fails the query only when the requested path
    // carries that step. Data the path never selects — another session, a step
    // past `max_steps` — must not make it fail, and the window stages must
    // never see the raw value: the scan replaces it with an empty label and
    // keeps the flag, so the failure is the guard's and not a window holding
    // an unbounded string.
    let mut rows = project_a_base(&a);
    rows.push(event(
        &a,
        "click-long",
        97,
        "$click",
        4,
        json!({"$pathname": "c".repeat(1025)}),
    ));
    seed(&admin, &rows).await;
    let mut over = forward(url("/"), 3);
    over["cleaning"] = user_cleaning();
    let input = insight(over, json!([]));
    let bare_input = insight(forward(url("/"), 3), json!([]));
    let compiled = compile_resolved(&reader, &input, context(&a))
        .await
        .unwrap();
    let bare = compile_resolved(&reader, &bare_input, context(&a))
        .await
        .unwrap();
    // A long `$pathname` rides a `$click` in a session the anchor never
    // reaches: the query succeeds, because a non-pageview's label is its event
    // name and the over-long property is data the path never steps on.
    assert!(
        compiled.execute(&reader).await.is_ok(),
        "a long pathname in a session the path never selects must not fail the query"
    );
    // The same property on a click in a session the path does carry: the
    // click's label is still its event name, and the cleaning chain reads at
    // most the capped prefix of the row's base, so the step counts.
    seed(
        &admin,
        &[event(
            &a,
            "a1",
            6,
            "$click",
            50,
            json!({"$pathname": "c".repeat(1025)}),
        )],
    )
    .await;
    let mut wide_paths = forward(url("/"), 6);
    wide_paths["cleaning"] = user_cleaning();
    let wide = compile_resolved(&reader, &insight(wide_paths, json!([])), context(&a))
        .await
        .unwrap();
    let clicked = paths_of(&wide, &reader).await;
    assert!(
        clicked
            .nodes
            .iter()
            .any(|node| node.label == "$click" && node.sessions == 1),
        "the click whose pathname is over-long still counts as its own label: {:?}",
        clicked.nodes
    );
    admin
        .query("ALTER TABLE turmeric.events DELETE WHERE project_id = ? AND uuid = '00000000-0000-0000-0000-000000000006' SETTINGS mutations_sync = 1")
        .bind(&a)
        .execute()
        .await
        .unwrap();
    // A long event name in a session the anchor never reaches is ignored.
    seed(
        &admin,
        &[event(&a, "name-long", 95, &"n".repeat(1025), 3, json!({}))],
    )
    .await;
    assert!(
        bare.execute(&reader).await.is_ok(),
        "a long event name in a session the path never selects must not fail the query"
    );
    // The same name on a step the path carries fails it, with and without
    // cleaning: the guard is the row's own flag, judged in the scan, not an
    // effect of the cleaning chain.
    seed(
        &admin,
        &[event(&a, "a1", 7, &"n".repeat(1025), 25, json!({}))],
    )
    .await;
    let error = compiled
        .execute(&reader)
        .await
        .expect_err("an event name past the label limit fails the query when the path carries it");
    assert!(
        error
            .to_string()
            .contains("a path step label exceeds the 1024-byte limit"),
        "{error}"
    );
    let bare_error = bare
        .execute(&reader)
        .await
        .expect_err("the label limit applies without cleaning too");
    assert!(
        bare_error
            .to_string()
            .contains("a path step label exceeds the 1024-byte limit"),
        "{bare_error}"
    );
    admin
        .query("ALTER TABLE turmeric.events DELETE WHERE project_id = ? AND uuid = '00000000-0000-0000-0000-000000000007' SETTINGS mutations_sync = 1")
        .bind(&a)
        .execute()
        .await
        .unwrap();
    // A step past `max_steps` is never exposed, so its length is irrelevant.
    seed(&admin, &[page(&a, "a1", 8, &"a".repeat(1025), 70)]).await;
    let beyond = insight(forward(url("/"), 3), json!([]));
    assert!(
        compile_resolved(&reader, &beyond, context(&a))
            .await
            .unwrap()
            .execute(&reader)
            .await
            .is_ok(),
        "a long step past max_steps must not fail the query"
    );
    admin
        .query("ALTER TABLE turmeric.events DELETE WHERE project_id = ? AND uuid = '00000000-0000-0000-0000-000000000008' SETTINGS mutations_sync = 1")
        .bind(&a)
        .execute()
        .await
        .unwrap();
    // The same length on a step the path carries fails it.
    seed(&admin, &[page(&a, "a1", 8, &"a".repeat(1025), 25)]).await;
    let error = compiled
        .execute(&reader)
        .await
        .expect_err("a pageview past the label limit fails the query when the path carries it");
    assert!(
        error
            .to_string()
            .contains("a path step label exceeds the 1024-byte limit"),
        "{error}"
    );
    admin
        .query("ALTER TABLE turmeric.events DELETE WHERE project_id = ? AND uuid = '00000000-0000-0000-0000-000000000008' SETTINGS mutations_sync = 1")
        .bind(&a)
        .execute()
        .await
        .unwrap();
    // An endpoint pattern substitutes a short label for a long raw path; the
    // raw path must still trip the cap when the path carries that step.
    seed_endpoints(
        &admin,
        &[EndpointRow {
            project_id: a.clone(),
            pattern: "/x/*".into(),
            version: 1,
            updated_at: at(0),
            deleted: 0,
        }],
    )
    .await;
    seed(
        &admin,
        &[page(&a, "a1", 9, &format!("/x/{}", "b".repeat(1022)), 25)],
    )
    .await;
    let error = bare
        .execute(&reader)
        .await
        .expect_err("an endpoint-matched long raw path fails the query");
    assert!(
        error
            .to_string()
            .contains("a path step label exceeds the 1024-byte limit"),
        "{error}"
    );
}

/// An over-long step beyond the requested window must not fail the query by
/// collapsing into the carried run before it. The blanked over-long label is
/// an empty string, the same label a valid empty page path produces and the
/// same label a cleaning rule can rewrite a carried step into, so the run
/// boundary is the label's validity flag, not the label text.
#[tokio::test]
async fn an_overlong_step_past_the_window_does_not_poison_the_carried_run() {
    let clickhouse_url = match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(value) => value,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("ClickHouse required")
        }
        Err(_) => return,
    };
    let _services = SERVICES.lock().await;
    let admin = turmeric_store::client(&clickhouse_url, "default", "");
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&admin, &control).await.unwrap();
    let (a, reader) = provision(&admin, &clickhouse_url, "paths-poison").await;
    let long = "z".repeat(1025);
    seed(
        &admin,
        &[
            page(&a, "empty", 1, "/start", 0),
            page(&a, "empty", 2, "", 10),
            page(&a, "empty", 3, &long, 20),
            page(&a, "cleaned", 4, "/start", 0),
            page(&a, "cleaned", 5, "/x", 10),
            event(&a, "cleaned", 6, &long, 20, json!({})),
        ],
    )
    .await;
    let mut empty = forward(url("/start"), 1);
    let empty_paths = paths_of(
        &compile_resolved(&reader, &insight(empty.clone(), json!([])), context(&a))
            .await
            .unwrap(),
        &reader,
    )
    .await;
    assert!(
        empty_paths.nodes.iter().any(|node| node.label == "/start"),
        "the empty step past max_steps must not fail the query: {:?}",
        empty_paths.nodes
    );
    empty["cleaning"] = json!([{"pattern": "^/x$", "alias": ""}]);
    let cleaned = paths_of(
        &compile_resolved(&reader, &insight(empty, json!([])), context(&a))
            .await
            .unwrap(),
        &reader,
    )
    .await;
    assert!(
        cleaned.nodes.iter().any(|node| node.label == "/start"),
        "the cleaned step past max_steps must not fail the query: {:?}",
        cleaned.nodes
    );
}

#[tokio::test]
async fn a_session_past_the_step_cap_fails_the_query() {
    let clickhouse_url = match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(value) => value,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("ClickHouse required")
        }
        Err(_) => return,
    };
    let _services = SERVICES.lock().await;
    let admin = turmeric_store::client(&clickhouse_url, "default", "");
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&admin, &control).await.unwrap();
    let (a, reader) = provision(&admin, &clickhouse_url, "paths-cap").await;
    // A normal session anchors at step two and counts.
    let normal = [
        page(&a, "ok", 41_003, "/f/first", 0),
        page(&a, "ok", 41_005, "/start", 1),
    ];
    seed(&admin, &normal).await;
    let compiled = compile_resolved(
        &reader,
        &insight(forward(url("/start"), 2), json!([])),
        context(&a),
    )
    .await
    .unwrap();
    let QueryResult::Paths(result) = compiled.execute(&reader).await.unwrap() else {
        panic!("expected paths");
    };
    assert_eq!(result.nodes.first().map(|node| node.sessions), Some(1));
    // More than the cap in one session fails the query explicitly: shortening
    // the session silently would change its counts and drop-offs.
    let mut rows = Vec::new();
    for index in 0..1000_u128 {
        rows.push(page(
            &a,
            "cap",
            40_000 + index * 2,
            &format!("/f/{index}"),
            index as i64,
        ));
    }
    rows.push(page(&a, "cap", 41_001, "/start", 1000));
    seed(&admin, &rows).await;
    let error = compiled
        .execute(&reader)
        .await
        .expect_err("a session past the step cap fails the query");
    assert!(
        error.to_string().contains("more than 1000 steps"),
        "{error}"
    );
}

/// A minimal path (one step, no cleaning) and a fuller one (more steps,
/// cleaning rules) each read the window's events in one scan. The fuller runs
/// first and may not read more rows than the minimal one measured right after.
/// On the shared CI table `read_rows` is granule resolution: a few thousand
/// rows are one 8192-row granule, so a project equality reports the whole
/// granule, not the project's rows, and an absolute count would only track
/// table growth from concurrent tests. A second scan in the fuller path would
/// still about double that read against a table that grows by comparatively
/// nothing between the two queries. Key extraction at representative scale is
/// `project_pruning.rs`, not this comparison.
#[tokio::test]
async fn paths_read_the_window_once() {
    let clickhouse_url = match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(value) => value,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("ClickHouse required")
        }
        Err(_) => return,
    };
    let _services = SERVICES.lock().await;
    let admin = turmeric_store::client(&clickhouse_url, "default", "");
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&admin, &control).await.unwrap();
    let (a, reader) = provision(&admin, &clickhouse_url, "paths-scan").await;
    let mut rows = project_a_base(&a);
    rows.extend(project_a_landing(&a));
    seed(&admin, &rows).await;

    let mut fuller = forward(url("/"), 3);
    fuller["cleaning"] = user_cleaning();
    let paths = compile_resolved(&reader, &insight(fuller, json!([])), context(&a))
        .await
        .unwrap();
    let read = paths
        .execute_measured(&reader, None, None, None, None)
        .await
        .unwrap()
        .read_rows
        .expect("the response carries a summary");
    let minimal = compile_resolved(
        &reader,
        &insight(forward(url("/"), 1), json!([])),
        context(&a),
    )
    .await
    .unwrap();
    let scanned = minimal
        .execute_measured(&reader, None, None, None, None)
        .await
        .unwrap()
        .read_rows
        .expect("the response carries a summary");
    assert!(scanned > 0, "the minimal path reads the window");
    assert!(
        read <= scanned,
        "the fuller path read {read} rows; the minimal single scan reads {scanned}"
    );
}

/// The whole result is one compact account: the exact JSON length fits, one
/// byte under refuses, and a budget below the result stops the read. The direct
/// execution without a budget keeps returning the full result.
#[tokio::test]
async fn paths_compact_result_budget_fits_exactly_and_refuses_one_byte_over() {
    let clickhouse_url = match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(value) => value,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("ClickHouse required")
        }
        Err(_) => return,
    };
    let _services = SERVICES.lock().await;
    let admin = turmeric_store::client(&clickhouse_url, "default", "");
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&admin, &control).await.unwrap();
    let (a, reader) = provision(&admin, &clickhouse_url, "paths-budget").await;
    seed(
        &admin,
        &[
            page(&a, "one", 50_001, "/a", 0),
            page(&a, "one", 50_002, "/b", 1),
            page(&a, "two", 50_003, "/a", 0),
            page(&a, "two", 50_004, "/c", 1),
        ],
    )
    .await;
    let compiled = compile_resolved(
        &reader,
        &insight(forward(url("/a"), 2), json!([])),
        context(&a),
    )
    .await
    .unwrap();
    let QueryResult::Paths(exact) = compiled.execute(&reader).await.unwrap() else {
        panic!("expected paths");
    };
    assert_eq!(exact.nodes.len(), 3);
    assert_eq!(exact.edges.len(), 2);
    let len = serde_json::to_vec(&exact).unwrap().len();
    let fitted = compiled
        .execute_measured(&reader, None, None, None, Some(ResultBudget::new(len)))
        .await
        .expect("the exact compact length fits");
    let QueryResult::Paths(fitted) = fitted.result else {
        panic!("expected paths");
    };
    assert_eq!(fitted, exact);
    let error = compiled
        .execute_measured(&reader, None, None, None, Some(ResultBudget::new(len - 1)))
        .await
        .expect_err("one byte under the compact result is refused");
    assert!(is_result_too_large(&error), "{error}");
    let error = compiled
        .execute_measured(&reader, None, None, None, Some(ResultBudget::new(len / 2)))
        .await
        .expect_err("a budget below the result stops the read");
    assert!(is_result_too_large(&error), "{error}");
}

#[tokio::test]
async fn saved_pattern_limit_is_enforced_by_the_mirror_read() {
    let clickhouse_url = match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(value) => value,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("ClickHouse required")
        }
        Err(_) => return,
    };
    let _services = SERVICES.lock().await;
    let admin = turmeric_store::client(&clickhouse_url, "default", "");
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&admin, &control).await.unwrap();
    let (project, reader) = provision(&admin, &clickhouse_url, "paths-limit").await;
    let rows: Vec<EndpointRow> = (0..33)
        .map(|index| EndpointRow {
            project_id: project.clone(),
            pattern: format!("/saved/{index}"),
            version: 1,
            updated_at: at(0),
            deleted: 0,
        })
        .collect();
    seed_endpoints(&admin, &rows).await;
    let Err(refused) = compile_resolved(
        &reader,
        &insight(forward(url("/"), 2), json!([])),
        context(&project),
    )
    .await
    else {
        panic!("a project over the saved-pattern limit is refused");
    };
    assert!(
        matches!(
            refused,
            turmeric_query::ResolveError::Insight(InsightError::SavedPatternLimit { max: 32, .. })
        ),
        "{refused:?}"
    );
}

/// Sampling keeps a session whole. A session shared by a kept actor and a
/// dropped one contributes nothing: dropping the dropped actor's middle step
/// and counting the edge across it would invent a path the session never took.
/// A session of one kept actor counts, and its count is the sample's own count,
/// not that count divided by the factor. Factor 1 is the unsampled result.
#[tokio::test]
async fn sampled_paths_keep_a_mixed_session_whole_and_do_not_scale() {
    let clickhouse_url = match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(value) => value,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("ClickHouse required")
        }
        Err(_) => return,
    };
    let _services = SERVICES.lock().await;
    let admin = turmeric_store::client(&clickhouse_url, "default", "");
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&admin, &control).await.unwrap();

    // The project id is the sample salt, so it is chosen in one hash query
    // until the three actors land where the regression needs them: `alpha`
    // kept, `beta` dropped, the empty identity kept. A random project can
    // drop `alpha`, which removes the shared session's anchor even without
    // the complete-session check, or keep both, which never removes the
    // middle step. Either way the invented-edge assertion would pass
    // without testing it.
    let factor = 0.25_f64;
    let kept_slots = (factor * 1_000_000.0).round() as u64;
    #[derive(clickhouse::Row, serde::Deserialize)]
    struct Actor {
        actor: String,
    }
    let salt = sampled_salt(&admin, kept_slots, true).await;
    let (project, reader) = provision_salt(&admin, &clickhouse_url, salt).await;
    let other = format!("paths-sample-b-{}", uuid::Uuid::new_v4().simple());
    {
        let record = turmeric_control::Project {
            id: uuid::Uuid::new_v4(),
            org_id: uuid::Uuid::new_v4(),
            slug: other.clone(),
            name: other.clone(),
            ch_project_id: other.clone(),
            version: 1,
            managed_by: None,
            created_at: Utc::now(),
        };
        turmeric_chaccess::ensure_project(&admin, &record)
            .await
            .unwrap();
    }

    let page_as =
        |project: &str, session: &str, uuid: u128, person: &str, path: &str, offset: i64| {
            let mut row = page(project, session, uuid, path, offset);
            row.distinct_id = person.to_owned();
            row
        };
    // `one` is a single actor. `shared` puts a second actor's `/b` between the
    // first actor's `/a` and `/c`, so dropping only the second would invent an
    // `/a -> /c` edge. `anon` has no distinct id: the empty identity.
    let rows = vec![
        page_as(&project, "one", 1, "alpha", "/a", 0),
        page_as(&project, "one", 2, "alpha", "/b", 10),
        page_as(&project, "one", 3, "alpha", "/c", 20),
        page_as(&project, "shared", 4, "alpha", "/a", 0),
        page_as(&project, "shared", 5, "beta", "/b", 10),
        page_as(&project, "shared", 6, "alpha", "/c", 20),
        page_as(&project, "anon", 7, "", "/a", 0),
        page_as(&project, "anon", 8, "", "/b", 10),
        page_as(&other, "foreign", 9, "alpha", "/a", 0),
        page_as(&other, "foreign", 10, "alpha", "/z", 10),
    ];
    seed(&admin, &rows).await;

    let kept: std::collections::BTreeSet<String> = admin
        .query(
            "SELECT actor FROM (SELECT arrayJoin(['alpha', 'beta', '']) AS actor) \
             WHERE cityHash64({project:String}, actor) % 1000000 < {sample_kept:UInt64}",
        )
        .with_setting("param_project", &project)
        .with_setting("param_sample_kept", kept_slots.to_string())
        .fetch_all::<Actor>()
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.actor)
        .collect();
    assert!(
        kept.contains("alpha") && !kept.contains("beta") && kept.contains(""),
        "the salt must partly sample the shared session, kept {kept:?}"
    );
    let mut expected: Vec<Vec<&str>> = Vec::new();
    if kept.contains("alpha") {
        expected.push(vec!["/a", "/b", "/c"]);
    }
    if kept.contains("alpha") && kept.contains("beta") {
        expected.push(vec!["/a", "/b", "/c"]);
    }
    if kept.contains("") {
        expected.push(vec!["/a", "/b"]);
    }
    let mut nodes: BTreeMap<(u32, &str), (u64, u64)> = BTreeMap::new();
    let mut edges: BTreeMap<(u32, &str, &str), u64> = BTreeMap::new();
    for labels in &expected {
        let end = labels.len().min(3);
        for index in 0..end {
            let node = nodes.entry((index as u32, labels[index])).or_insert((0, 0));
            node.0 += 1;
            if index + 1 == end {
                node.1 += 1;
            } else if index < 2 {
                *edges
                    .entry((index as u32, labels[index], labels[index + 1]))
                    .or_insert(0) += 1;
            }
        }
    }

    let mut sampled = insight(forward(url("/a"), 2), json!([]));
    sampled.sampling = Some(turmeric_query::Sampling { factor });
    let result = run(&sampled, &project, &reader).await;
    let estimate = result
        .sampling
        .clone()
        .expect("a sampled path carries its estimate");
    assert_eq!(estimate.method, "actor");
    assert_eq!(estimate.kept_slots, kept_slots);
    let got_nodes: BTreeMap<(u32, &str), (u64, u64)> = result
        .nodes
        .iter()
        .map(|node| {
            (
                (node.index, node.label.as_str()),
                (node.sessions, node.drop_off),
            )
        })
        .collect();
    let got_edges: BTreeMap<(u32, &str, &str), u64> = result
        .edges
        .iter()
        .map(|edge| {
            (
                (
                    edge.source.index,
                    edge.source.label.as_str(),
                    edge.target.label.as_str(),
                ),
                edge.sessions,
            )
        })
        .collect();
    assert_eq!(got_nodes, nodes, "kept {kept:?}");
    assert_eq!(got_edges, edges, "kept {kept:?}");
    assert!(
        !result
            .edges
            .iter()
            .any(|edge| edge.source.label == "/a" && edge.target.label == "/c"),
        "a dropped middle step must not become an edge"
    );

    // Factor 1 is the unsampled result: every session, and no estimate.
    let mut exact = insight(forward(url("/a"), 2), json!([]));
    exact.sampling = Some(turmeric_query::Sampling { factor: 1.0 });
    let exact_result = run(&exact, &project, &reader).await;
    assert!(exact_result.sampling.is_none(), "factor 1 is exact");
    assert_eq!(
        exact_result,
        PathsResult {
            nodes: vec![
                node(0, "/a", 3, 0),
                node(1, "/b", 3, 1),
                node(2, "/c", 2, 2),
            ],
            edges: vec![edge((0, "/a"), (1, "/b"), 3), edge((1, "/b"), (2, "/c"), 2),],
            sampling: None,
        }
    );

    // Reverse reads the same kept sessions backwards. The shared session is
    // only partly sampled, so it contributes neither the `/c` anchor nor an
    // edge across its dropped middle step. `one` ends at `/a`, so that node
    // drops off and the two edges each count one session.
    let mut reversed = insight(reverse(url("/c"), 2), json!([]));
    reversed.sampling = Some(turmeric_query::Sampling { factor });
    let reversed_result = run(&reversed, &project, &reader).await;
    assert_eq!(
        reversed_result,
        PathsResult {
            nodes: vec![
                node(0, "/c", 1, 0),
                node(1, "/b", 1, 0),
                node(2, "/a", 1, 1),
            ],
            edges: vec![edge((0, "/c"), (1, "/b"), 1), edge((1, "/b"), (2, "/a"), 1),],
            sampling: reversed_result.sampling.clone(),
        }
    );
    assert_eq!(
        reversed_result
            .sampling
            .as_ref()
            .map(|estimate| estimate.kept_slots),
        Some(kept_slots)
    );

    // Project B's session never reaches A's reader.
    let error = compile_resolved(&reader, &sampled, context(&other))
        .await
        .expect_err("A's reader cannot compile project B's sampled SQL");
    assert!(
        error.to_string().contains("belongs to another project"),
        "{error}"
    );
}

/// A person filter matching only the kept actor must not hide the dropped
/// actor from the completeness window: the filter rides the page scan as a
/// per-row match and applies only after the window has flagged the session,
/// so the mixed session stays excluded instead of closing across the gap.
/// Unsampled, the same filter shapes the steps and the `/a -> /c` edge
/// exists, proving the exclusion is the completeness rule, not the filter
/// emptying the window.
#[tokio::test]
async fn a_person_filter_cannot_hide_a_dropped_actor_from_the_completeness_window() {
    let clickhouse_url = match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(value) => value,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("ClickHouse required")
        }
        Err(_) => return,
    };
    let _services = SERVICES.lock().await;
    let admin = turmeric_store::client(&clickhouse_url, "default", "");
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&admin, &control).await.unwrap();

    // The project id salts the sample: choose one that keeps `alpha` and
    // drops `beta`, so `shared` is mixed exactly when the completeness
    // check runs.
    let factor = 0.25_f64;
    let kept_slots = (factor * 1_000_000.0).round() as u64;
    let salt = sampled_salt(&admin, kept_slots, false).await;
    let (project, reader) = provision_salt(&admin, &clickhouse_url, salt).await;

    // `one` is alpha alone. `shared` puts beta's `/b` between alpha's `/a`
    // and `/c`. Only alpha carries the person property the filter matches.
    fn page_as(
        project: &str,
        session: &str,
        uuid: u128,
        person: &str,
        plan: bool,
        path: &str,
        offset: i64,
    ) -> Seed {
        let mut row = page(project, session, uuid, path, offset);
        row.distinct_id = person.to_owned();
        if plan {
            row.person_properties = r#"{"plan":"paid"}"#.to_owned();
        }
        row
    }
    let rows = vec![
        page_as(&project, "one", 1, "alpha", true, "/a", 0),
        page_as(&project, "one", 2, "alpha", true, "/b", 10),
        page_as(&project, "one", 3, "alpha", true, "/c", 20),
        page_as(&project, "shared", 4, "alpha", true, "/a", 0),
        page_as(&project, "shared", 5, "beta", false, "/b", 10),
        page_as(&project, "shared", 6, "alpha", true, "/c", 20),
    ];
    seed(&admin, &rows).await;

    let plan_filter = json!([
        {"source": "person", "key": "plan", "operator": "is", "values": [{"type": "string", "value": "paid"}]}
    ]);
    let mut sampled = insight(forward(url("/a"), 2), plan_filter.clone());
    sampled.sampling = Some(turmeric_query::Sampling { factor });
    let result = run(&sampled, &project, &reader).await;
    let estimate = result
        .sampling
        .clone()
        .expect("a sampled path carries its estimate");
    assert_eq!(estimate.kept_slots, kept_slots);
    assert_eq!(
        result,
        PathsResult {
            nodes: vec![
                node(0, "/a", 1, 0),
                node(1, "/b", 1, 0),
                node(2, "/c", 1, 1),
            ],
            edges: vec![edge((0, "/a"), (1, "/b"), 1), edge((1, "/b"), (2, "/c"), 1)],
            sampling: result.sampling.clone(),
        }
    );
    assert!(
        !result
            .edges
            .iter()
            .any(|edge| edge.source.label == "/a" && edge.target.label == "/c"),
        "the mixed session must stay excluded under a person filter matching only the kept actor"
    );

    // The same filter without sampling shapes the steps instead: `shared`
    // keeps alpha's `/a` and `/c`, loses beta's `/b`, and the `/a -> /c`
    // edge exists.
    let mut exact = insight(forward(url("/a"), 2), plan_filter);
    exact.sampling = Some(turmeric_query::Sampling { factor: 1.0 });
    let exact_result = run(&exact, &project, &reader).await;
    assert!(exact_result.sampling.is_none(), "factor 1 is exact");
    assert_eq!(
        exact_result,
        PathsResult {
            nodes: vec![
                node(0, "/a", 2, 0),
                node(1, "/b", 1, 0),
                node(1, "/c", 1, 1),
                node(2, "/c", 1, 1),
            ],
            edges: vec![
                edge((0, "/a"), (1, "/b"), 1),
                edge((0, "/a"), (1, "/c"), 1),
                edge((1, "/b"), (2, "/c"), 1),
            ],
            sampling: None,
        }
    );

    // The step cap sits below the completeness decision, so a session past
    // 1000 steps fails the query even when its actor is dropped and its
    // steps never enter the result: the window's input stays bounded, and
    // the cap is not silently bypassed by the discard.
    let flood: Vec<Seed> = (0..1001_u128)
        .map(|index| {
            page_as(
                &project,
                "flood",
                40_000 + index,
                "beta",
                false,
                "/flood",
                index as i64,
            )
        })
        .collect();
    seed(&admin, &flood).await;
    let error = compile_resolved(&reader, &sampled, context(&project))
        .await
        .unwrap()
        .execute(&reader)
        .await
        .expect_err("a dropped actor's long session still fails the step cap");
    assert!(
        error.to_string().contains("more than 1000 steps"),
        "{error}"
    );
}

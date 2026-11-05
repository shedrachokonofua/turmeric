use turmeric_query::{
    Aggregation, BotHandling, Breakdown, DateRange, Duration, DurationUnit, Exclusion,
    FilterOperator, FilterSource, FilterValue, FunnelOrder, FunnelStep, Funnels, INSIGHT_VERSION,
    Insight, InsightError, InsightKind, InsightProblem, Interval, Lifecycle, Math, OtherBucket,
    PathCleaning, PathDirection, PathPoint, Paths, PropertyFilter, RangeUnit, Retention,
    RetentionEvent, RetentionUnit, Sampling, Series, Stickiness, TopLimit, Trends, TrendsDisplay,
};

fn base(kind: InsightKind) -> Insight {
    Insight {
        version: INSIGHT_VERSION,
        date_range: DateRange::Relative {
            count: 14,
            unit: RangeUnit::Day,
        },
        interval: Interval::Day,
        filters: Vec::new(),
        filter_test_accounts: false,
        bots: BotHandling::Include,
        sampling: None,
        limit: None,
        insight: kind,
    }
}

fn trends(formula: Option<&str>, series: usize) -> Insight {
    base(InsightKind::Trends(Trends {
        series: (0..series)
            .map(|index| Series::Event {
                name: format!("event-{index}"),
                math: Math::Total,
            })
            .collect(),
        formula: formula.map(str::to_owned),
        breakdown: None,
        compare_previous: false,
        cumulative: false,
        display: TrendsDisplay::Line,
    }))
}

fn problem_code(insight: &Insight) -> &'static str {
    let error = turmeric_query::validate(insight).expect_err("spec must fail");
    let problem = InsightProblem::from(&error);
    assert_eq!(problem.status, 400);
    assert_eq!(problem.title, "Invalid insight spec");
    assert!(problem.r#type.ends_with(error.code()));
    assert!(!problem.errors.is_empty());
    let body = problem.to_body();
    assert_eq!(body["status"], 400);
    assert_eq!(body["code"], error.code());
    error.code()
}

#[test]
fn a_minimal_trends_spec_validates() {
    turmeric_query::validate(&trends(None, 1)).unwrap();
}

#[test]
fn version_must_be_the_contract_version() {
    let mut insight = trends(None, 1);
    insight.version = 2;
    assert_eq!(problem_code(&insight), "unsupported-version");
    assert!(matches!(
        turmeric_query::validate(&insight),
        Err(InsightError::Version {
            found: 2,
            expected: INSIGHT_VERSION
        })
    ));
}

#[test]
fn absolute_range_must_move_forward_and_relative_range_must_be_nonempty() {
    let mut insight = trends(None, 1);
    insight.date_range = DateRange::Absolute {
        since: "2026-10-02T00:00:00Z".into(),
        until: "2026-10-01T00:00:00Z".into(),
    };
    assert_eq!(problem_code(&insight), "date-order");

    insight.date_range = DateRange::Absolute {
        since: "2026-10-01T00:00:00Z".into(),
        until: "2026-10-01T00:00:00Z".into(),
    };
    assert_eq!(problem_code(&insight), "date-order");

    insight.date_range = DateRange::Relative {
        count: 0,
        unit: RangeUnit::Week,
    };
    assert_eq!(problem_code(&insight), "empty-range");
}

#[test]
fn interval_finer_than_the_range_cap_is_rejected() {
    let mut insight = trends(None, 1);
    insight.interval = Interval::Minute;
    insight.date_range = DateRange::Relative {
        count: 2,
        unit: RangeUnit::Day,
    };
    assert_eq!(problem_code(&insight), "interval-too-fine");

    insight.date_range = DateRange::Relative {
        count: 12,
        unit: RangeUnit::Hour,
    };
    turmeric_query::validate(&insight).unwrap();

    insight.interval = Interval::Hour;
    insight.date_range = DateRange::Absolute {
        since: "2026-01-01T00:00:00Z".into(),
        until: "2026-03-01T00:00:00Z".into(),
    };
    assert_eq!(problem_code(&insight), "interval-too-fine");
}

#[test]
fn formula_must_name_existing_series_and_parse() {
    assert_eq!(problem_code(&trends(Some("A + C"), 2)), "unknown-series");
    assert_eq!(
        problem_code(&trends(Some("1 + 2"), 2)),
        "formula-without-series"
    );
    assert_eq!(problem_code(&trends(Some("A +"), 1)), "formula-syntax");
    assert_eq!(problem_code(&trends(Some("(A + B"), 2)), "formula-syntax");
    assert_eq!(problem_code(&trends(Some("A + $b"), 2)), "formula-syntax");
    turmeric_query::validate(&trends(Some("(A + B) / 2"), 2)).unwrap();
    turmeric_query::validate(&trends(Some("A"), 1)).unwrap();
    for formula in [
        "(".repeat(100_000),
        format!("{}A", "-".repeat(100_000)),
        vec!["A"; 100_000].join("+"),
    ] {
        let head: String = formula.chars().take(20).collect();
        assert_eq!(
            problem_code(&trends(Some(&formula), 2)),
            "formula-syntax",
            "{head}"
        );
    }
    turmeric_query::validate(&trends(Some(&vec!["A"; 100].join("+")), 1)).unwrap();
    for formula in [
        "A B", "A + * B", "A + ()", "A + 1..2", "", "()", "A( B)", "A + .", "A + 1.", "A + 1 2",
        "A + 1e2", "A + )B(", "A / / B",
    ] {
        assert_eq!(
            problem_code(&trends(Some(formula), 2)),
            "formula-syntax",
            "{formula:?}"
        );
    }
    for formula in [
        "-A",
        "A * -B",
        "A + +B",
        "A + .25",
        "(A + 1.25) / (B - 2)",
        " (( A )) + B * 12 ",
    ] {
        turmeric_query::validate(&trends(Some(formula), 2)).unwrap();
    }
}

#[test]
fn funnel_needs_two_steps_and_exclusions_inside_them() {
    let mut insight = base(InsightKind::Funnels(Funnels {
        steps: vec![FunnelStep::Event {
            name: "only".into(),
        }],
        order: FunnelOrder::Strict,
        conversion_window: Duration {
            count: 1,
            unit: DurationUnit::Day,
        },
        exclusions: Vec::new(),
        hold_constant: None,
        breakdown: None,
        time_to_convert: false,
    }));
    assert_eq!(problem_code(&insight), "funnel-steps");

    insight.insight = InsightKind::Funnels(Funnels {
        steps: vec![
            FunnelStep::Event {
                name: "view".into(),
            },
            FunnelStep::Action {
                name: "signup".into(),
            },
        ],
        order: FunnelOrder::Ordered,
        conversion_window: Duration {
            count: 7,
            unit: DurationUnit::Day,
        },
        exclusions: vec![Exclusion {
            step: FunnelStep::Event {
                name: "logout".into(),
            },
            after_step: 2,
        }],
        hold_constant: None,
        breakdown: None,
        time_to_convert: true,
    });
    assert_eq!(problem_code(&insight), "exclusion-step");

    if let InsightKind::Funnels(funnels) = &mut insight.insight {
        funnels.exclusions[0].after_step = 1;
    }
    turmeric_query::validate(&insight).unwrap();
}

#[test]
fn retention_brackets_are_strictly_ascending() {
    let mut insight = base(InsightKind::Retention(Retention {
        start: RetentionEvent::Event {
            name: "signup".into(),
        },
        returning: RetentionEvent::VirtualEvent {
            name: "active".into(),
        },
        brackets: vec![1, 1, 4],
        unit: RetentionUnit::Week,
        aggregation: Aggregation::Person,
    }));
    assert_eq!(problem_code(&insight), "retention-brackets");

    if let InsightKind::Retention(retention) = &mut insight.insight {
        retention.brackets = vec![0, 2];
    }
    assert_eq!(problem_code(&insight), "retention-brackets");

    if let InsightKind::Retention(retention) = &mut insight.insight {
        retention.brackets = vec![1, 3, 7];
    }
    turmeric_query::validate(&insight).unwrap();
}

#[test]
fn retention_window_is_capped_in_its_own_unit() {
    let mut insight = base(InsightKind::Retention(Retention {
        start: RetentionEvent::Event {
            name: "signup".into(),
        },
        returning: RetentionEvent::Event {
            name: "open".into(),
        },
        brackets: Vec::new(),
        unit: RetentionUnit::Day,
        aggregation: Aggregation::Person,
    }));
    // The chart interval has its own cap, and `base` uses day. A month
    // interval keeps that cap out of the way so only the retention window's
    // cap decides these windows.
    insight.interval = Interval::Month;
    // 2026-01-01 plus 1000 days is 2028-09-27, exactly at the cap.
    insight.date_range = DateRange::Absolute {
        since: "2026-01-01T00:00:00Z".into(),
        until: "2028-09-27T00:00:00Z".into(),
    };
    turmeric_query::validate(&insight).unwrap();

    insight.date_range = DateRange::Absolute {
        since: "2026-01-01T00:00:00Z".into(),
        until: "2028-09-28T00:00:00Z".into(),
    };
    assert_eq!(problem_code(&insight), "retention-window");

    // A week cohort spans seven days, so 1000 weeks is exactly at the cap.
    if let InsightKind::Retention(retention) = &mut insight.insight {
        retention.unit = RetentionUnit::Week;
    }
    insight.date_range = DateRange::Relative {
        count: 1000,
        unit: RangeUnit::Week,
    };
    turmeric_query::validate(&insight).unwrap();
    insight.date_range = DateRange::Relative {
        count: 1001,
        unit: RangeUnit::Week,
    };
    assert_eq!(problem_code(&insight), "retention-window");
}

#[test]
fn paths_need_an_anchor_and_honest_cleaning_aliases() {
    let mut insight = base(InsightKind::Paths(Paths {
        direction: PathDirection::Forward,
        start: None,
        end: Some(PathPoint::Url {
            path: "/done".into(),
        }),
        cleaning: Vec::new(),
        endpoint_patterns: Vec::new(),
        max_steps: 5,
    }));
    assert_eq!(problem_code(&insight), "path-anchor");

    insight.insight = InsightKind::Paths(Paths {
        direction: PathDirection::Reverse,
        start: Some(PathPoint::Event {
            name: "purchase".into(),
        }),
        end: None,
        cleaning: Vec::new(),
        endpoint_patterns: Vec::new(),
        max_steps: 5,
    });
    assert_eq!(problem_code(&insight), "path-anchor");

    insight.insight = InsightKind::Paths(Paths {
        direction: PathDirection::Forward,
        start: Some(PathPoint::Url { path: "/".into() }),
        end: None,
        cleaning: vec![PathCleaning {
            pattern: r"/user/(?P<id>[^/]+)".into(),
            alias: r"/user/\1".into(),
        }],
        endpoint_patterns: vec!["api".into()],
        max_steps: 5,
    });
    // A named group is a capturing group: `\1` names it, `\2` has no group.
    if let InsightKind::Paths(paths) = &mut insight.insight {
        paths.cleaning[0].alias = r"/user/\2".into();
    }
    assert_eq!(problem_code(&insight), "path-alias-group");
    if let InsightKind::Paths(paths) = &mut insight.insight {
        paths.cleaning[0].pattern = r"/user/([^/]+)".into();
        paths.cleaning[0].alias = r"/user/\1".into();
    }
    turmeric_query::validate(&insight).unwrap();

    // The SDK's own `$` events are not steps, so they cannot anchor a path.
    insight.insight = InsightKind::Paths(Paths {
        direction: PathDirection::Forward,
        start: Some(PathPoint::Event {
            name: "$pageleave".into(),
        }),
        end: None,
        cleaning: Vec::new(),
        endpoint_patterns: Vec::new(),
        max_steps: 5,
    });
    assert_eq!(problem_code(&insight), "path-anchor-event");
}

#[test]
fn sampling_factor_and_top_n_are_bounded() {
    let mut insight = trends(None, 1);
    insight.sampling = Some(Sampling { factor: 0.0 });
    assert_eq!(problem_code(&insight), "sampling-factor");
    insight.sampling = Some(Sampling { factor: 1.5 });
    assert_eq!(problem_code(&insight), "sampling-factor");
    insight.sampling = Some(Sampling { factor: f64::NAN });
    assert_eq!(problem_code(&insight), "sampling-factor");
    insight.sampling = Some(Sampling { factor: 0.25 });
    turmeric_query::validate(&insight).unwrap();

    insight.limit = Some(TopLimit {
        n: 0,
        other: OtherBucket::Other,
    });
    assert_eq!(problem_code(&insight), "top-limit");
}

#[test]
fn filter_operators_must_match_the_value_type() {
    let mut insight = trends(None, 1);
    insight.filters = vec![PropertyFilter {
        source: FilterSource::Event,
        group_type: None,
        key: "amount".into(),
        operator: FilterOperator::Gt,
        values: vec![FilterValue::String("high".into())],
    }];
    assert_eq!(problem_code(&insight), "filter-operator");

    insight.filters[0].operator = FilterOperator::Contains;
    insight.filters[0].values = vec![FilterValue::Number(10.0)];
    assert_eq!(problem_code(&insight), "filter-operator");

    insight.filters[0].operator = FilterOperator::Regex;
    insight.filters[0].values = vec![FilterValue::Bool(true)];
    assert_eq!(problem_code(&insight), "filter-operator");

    insight.filters[0].operator = FilterOperator::IsSet;
    insight.filters[0].values = vec![FilterValue::String("x".into())];
    assert_eq!(problem_code(&insight), "filter-operator");

    insight.filters[0].operator = FilterOperator::IsNotSet;
    insight.filters[0].values.clear();
    turmeric_query::validate(&insight).unwrap();

    insight.filters[0].operator = FilterOperator::Gte;
    insight.filters[0].values = vec![FilterValue::Number(10.0)];
    turmeric_query::validate(&insight).unwrap();
}

#[test]
fn stickiness_and_lifecycle_share_the_common_fields() {
    turmeric_query::validate(&base(InsightKind::Stickiness(Stickiness {
        event: RetentionEvent::Event {
            name: "opened".into(),
        },
        aggregation: Aggregation::Group {
            group_type: "company".into(),
        },
    })))
    .unwrap();
    turmeric_query::validate(&base(InsightKind::Lifecycle(Lifecycle {
        event: RetentionEvent::Action {
            name: "any-active".into(),
        },
        aggregation: Aggregation::Person,
    })))
    .unwrap();
}

#[test]
fn malformed_json_is_a_problem() {
    let error = turmeric_query::parse(b"{}").unwrap_err();
    assert_eq!(error.code(), "invalid-json");
    let problem = InsightProblem::from(&error);
    assert_eq!(problem.to_body()["errors"][0]["pointer"], "/");
}

#[test]
fn a_valid_breakdown_cohort_is_only_a_placeholder() {
    let mut insight = trends(Some("A / B"), 2);
    if let InsightKind::Trends(trends) = &mut insight.insight {
        trends.breakdown = Some(Breakdown::Cohort {
            name: "activated".into(),
        });
        trends.compare_previous = true;
        trends.cumulative = true;
        trends.display = TrendsDisplay::Bar;
    }
    insight.filter_test_accounts = true;
    insight.bots = BotHandling::Exclude;
    insight.limit = Some(TopLimit {
        n: 8,
        other: OtherBucket::Other,
    });
    turmeric_query::validate(&insight).unwrap();
}

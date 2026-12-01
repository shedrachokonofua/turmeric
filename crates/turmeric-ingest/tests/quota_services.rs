//! The evaluator against real Postgres project_settings and ClickHouse
//! evidence: cached settings, partial visibility, unrelated usage, limits,
//! rollover and late-record days.
use chrono::{DateTime, Days, Duration, NaiveDate, Utc};
use clickhouse::Client;
use std::sync::{
    Arc,
    atomic::{AtomicI64, Ordering},
};
use turmeric_control::{Actor, Control, NewProject, ProjectPatch, ProjectSettings};
use turmeric_ingest::quota::*;
use turmeric_protocol::usage::Contribution;
use turmeric_store::quota::DatabaseSource;
use uuid::Uuid;

struct TestClock(AtomicI64);

impl TestClock {
    fn at(now: DateTime<Utc>) -> Self {
        Self(AtomicI64::new(now.timestamp()))
    }

    fn set(&self, now: DateTime<Utc>) {
        self.0.store(now.timestamp(), Ordering::SeqCst);
    }

    fn advance(&self, by: Duration) {
        self.0.fetch_add(by.num_seconds(), Ordering::SeqCst);
    }
}

impl Clock for TestClock {
    fn now(&self) -> DateTime<Utc> {
        DateTime::from_timestamp(self.0.load(Ordering::SeqCst), 0).unwrap()
    }
}

async fn event(client: &Client, project: &str, id: Uuid, ts: DateTime<Utc>) {
    client
        .query(
            "INSERT INTO turmeric.events (project_id, uuid, ts, expire_at) \
             VALUES (?, toUUID(?), toDateTime64(?, 3, 'UTC'), now() + INTERVAL 1 DAY)",
        )
        .bind(project)
        .bind(id.to_string())
        .bind(ts.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
        .execute()
        .await
        .unwrap();
}

fn charge(tag: &[u8], ts: DateTime<Utc>, events: u64) -> Charge {
    Charge::at(
        Contribution::Event(Uuid::new_v4()),
        Fingerprint::of(tag),
        ts,
        Counters {
            events,
            ..Counters::default()
        },
    )
}

fn request() -> RequestId {
    RequestId::Batch(Uuid::new_v4().to_string())
}

fn event_id(charge: &Charge) -> Uuid {
    match charge.identity {
        Contribution::Event(id) => id,
        _ => panic!("event charge"),
    }
}

async fn limit(control: &Control, project: Uuid, events: Option<i64>) {
    let mut settings = control.settings(project).await.unwrap();
    settings.max_events_per_day = events;
    control
        .patch_project(
            project,
            ProjectPatch {
                settings: Some(settings),
                ..ProjectPatch::default()
            },
            &turmeric_control::Precondition::unconditional(),
            &Actor::Platform,
        )
        .await
        .unwrap();
}

fn at(day: NaiveDate, hour: u32) -> DateTime<Utc> {
    day.and_hms_opt(hour, 0, 0).unwrap().and_utc()
}

struct Harness {
    evaluator: Evaluator,
    id: Uuid,
    ch_project: String,
}

impl Harness {
    async fn admit(&self, tag: &str, charges: Vec<Charge>) -> Decision {
        self.evaluator
            .admit(
                self.id,
                &self.ch_project,
                request(),
                Fingerprint::of(tag.as_bytes()),
                charges,
            )
            .await
            .unwrap()
    }

    async fn refresh(&self) {
        self.evaluator
            .refresh(self.id, &self.ch_project)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn quota_evaluator_uses_durable_evidence_and_settings() {
    let Ok(database_url) = std::env::var("TURMERIC_DATABASE_URL") else {
        assert_ne!(
            std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref(),
            Ok("1")
        );
        eprintln!("skipping: TURMERIC_DATABASE_URL not set");
        return;
    };
    let Ok(clickhouse_url) = std::env::var("TURMERIC_CLICKHOUSE_URL") else {
        assert_ne!(
            std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref(),
            Ok("1")
        );
        eprintln!("skipping: TURMERIC_CLICKHOUSE_URL not set");
        return;
    };
    let control = Control::connect(&database_url).await.unwrap();
    control.migrate().await.unwrap();
    let clickhouse = Client::default().with_url(clickhouse_url);
    turmeric_store::migrate(&clickhouse, &control)
        .await
        .unwrap();

    let suffix = Uuid::new_v4().simple().to_string();
    let org = control
        .create_org(&format!("quota-{suffix}"), "Quota", &Actor::Platform)
        .await
        .unwrap();
    let created = control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: "q".into(),
                name: "Quota".into(),
                ch_project_id: format!("quota-{suffix}"),
                origins: vec!["https://q.test".into()],
                settings: ProjectSettings::default(),
            },
            &Actor::Platform,
        )
        .await
        .unwrap();
    let id = created.project.id;
    let ch_project = created.project.ch_project_id.clone();

    let today = Utc::now().date_naive();
    let clock = Arc::new(TestClock::at(at(today, 12)));
    let harness = Harness {
        evaluator: Evaluator::new(
            Arc::new(DatabaseSource {
                control: control.clone(),
                clickhouse: clickhouse.clone(),
            }),
            clock.clone(),
        ),
        id,
        ch_project: ch_project.clone(),
    };

    // Default project_settings are unlimited.
    let a = charge(b"a", clock.now(), 1);
    let b = charge(b"b", clock.now(), 1);
    let c = charge(b"c", clock.now(), 1);
    assert_eq!(
        harness
            .admit("abc", vec![a.clone(), b.clone(), c.clone()])
            .await,
        Decision::Accepted
    );

    // A limit written to Postgres is not visible until the cache expires.
    limit(&control, id, Some(1)).await;
    let d = charge(b"d", clock.now(), 1);
    assert_eq!(
        harness.admit("d", vec![d.clone()]).await,
        Decision::Accepted,
        "the cached NULL limit still applies"
    );
    harness.refresh().await;
    assert_eq!(
        harness.admit("e", vec![charge(b"e", clock.now(), 1)]).await,
        Decision::Rejected,
        "after a refresh the real limit of 1 applies"
    );

    // Partial publication: `a` is stored, `b`, `c` and `d` are only local.
    event(&clickhouse, &ch_project, event_id(&a), clock.now()).await;
    harness
        .evaluator
        .finish(id, &ch_project, &a.identity, a.day, Outcome::Published)
        .await
        .unwrap();
    harness.refresh().await;
    assert_eq!(
        harness.admit("f", vec![charge(b"f", clock.now(), 1)]).await,
        Decision::Rejected,
        "1 visible + 3 local residuals + 1 new exceeds 1"
    );

    // Publish the rest. The baseline then counts them and their residuals are
    // zero: no double count and no second charge for the same identity.
    for reserved in [&b, &c, &d] {
        event(&clickhouse, &ch_project, event_id(reserved), clock.now()).await;
        harness
            .evaluator
            .finish(
                id,
                &ch_project,
                &reserved.identity,
                reserved.day,
                Outcome::Published,
            )
            .await
            .unwrap();
    }
    harness.refresh().await;
    assert_eq!(
        harness.admit("a-again", vec![a.clone()]).await,
        Decision::Accepted,
        "a visible contribution retried under its identity is not charged again"
    );
    let mut changed = a.clone();
    changed.amount.events = 2;
    assert!(
        harness
            .evaluator
            .admit(
                id,
                &ch_project,
                request(),
                Fingerprint::of(b"a-again"),
                vec![changed],
            )
            .await
            .is_err(),
        "the retained identity still detects a conflicting charge"
    );

    // Raising the limit in Postgres admits one more event: 4 visible + 1.
    limit(&control, id, Some(5)).await;
    clock.advance(Duration::seconds(61));
    let g = charge(b"g", clock.now(), 1);
    assert_eq!(
        harness.admit("g", vec![g.clone()]).await,
        Decision::Accepted
    );
    assert_eq!(
        harness.admit("h", vec![charge(b"h", clock.now(), 1)]).await,
        Decision::Rejected
    );

    // A record from another replica raises the day's usage but must not
    // retire the local reservation: `g` is still publishable and still
    // occupies its slot.
    event(&clickhouse, &ch_project, Uuid::new_v4(), clock.now()).await;
    harness.refresh().await;
    assert!(
        harness
            .evaluator
            .publishable(id, &ch_project, &g.identity, g.day)
            .await
    );
    assert_eq!(
        harness.admit("i", vec![charge(b"i", clock.now(), 1)]).await,
        Decision::Rejected
    );
    event(&clickhouse, &ch_project, event_id(&g), clock.now()).await;
    harness
        .evaluator
        .finish(id, &ch_project, &g.identity, g.day, Outcome::Published)
        .await
        .unwrap();
    harness.refresh().await;

    // UTC rollover: the new day starts empty even though ClickHouse holds
    // this day's rows, and a record retained from the old day keeps charging
    // the old day, which is already over the cap.
    let tomorrow = today.checked_add_days(Days::new(1)).unwrap();
    clock.set(at(tomorrow, 0) + Duration::seconds(30));
    assert_eq!(
        harness
            .admit("late", vec![charge(b"late", at(today, 23), 1)])
            .await,
        Decision::Rejected
    );
    assert_eq!(
        harness.admit("k", vec![charge(b"k", clock.now(), 5)]).await,
        Decision::Accepted,
        "the new day has no durable usage"
    );
    assert_eq!(
        harness.admit("l", vec![charge(b"l", clock.now(), 1)]).await,
        Decision::Rejected
    );

    // NULL again means unlimited, from the same real settings row.
    limit(&control, id, None).await;
    clock.advance(Duration::seconds(61));
    assert_eq!(
        harness
            .admit("j", vec![charge(b"j", clock.now(), 1000)])
            .await,
        Decision::Accepted
    );

    println!(
        "quota evaluator: cached settings, real limits, partial and full visibility, \
         unrelated replica usage, raised/NULL limits, rollover and late-record days passed"
    );
}

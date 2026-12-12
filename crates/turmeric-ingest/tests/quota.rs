//! Behaviour of the quota evaluator without services: concurrency, caching,
//! refresh races, reconciliation, limits, outcomes, retries and rollover.
use chrono::{DateTime, Duration, Utc};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicI64, Ordering},
};
use tokio::sync::{Mutex, Notify, Semaphore};
use turmeric_ingest::quota::*;
use turmeric_protocol::usage::{
    Contribution, DayRange, Evidence, Quota, Usage, VisibleContribution,
};
use uuid::Uuid;

const DAY: &str = "2026-10-27T12:00:00Z";

struct TestClock(AtomicI64);

impl TestClock {
    fn at(rfc3339: &str) -> Self {
        Self(AtomicI64::new(
            rfc3339.parse::<DateTime<Utc>>().unwrap().timestamp(),
        ))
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

#[derive(Default)]
struct Content {
    quota: Quota,
    usage: u64,
    visible: Vec<(Contribution, u64)>,
}

struct Data {
    content: Mutex<Content>,
    /// Held while `blocking` is set, so a refresh can be suspended mid-read.
    gate: Semaphore,
    entered: Notify,
    blocking: AtomicBool,
}

impl Source for Data {
    fn settings(&self, _: Uuid) -> ReadFuture<'_, Quota> {
        Box::pin(async { Ok(self.content.lock().await.quota) })
    }

    fn evidence<'a>(
        &'a self,
        _: &'a str,
        range: DayRange,
        candidates: &'a [Contribution],
    ) -> ReadFuture<'a, Evidence> {
        Box::pin(async move {
            let (usage, visible) = {
                let content = self.content.lock().await;
                (content.usage, content.visible.clone())
            };
            if self.blocking.load(Ordering::SeqCst) {
                self.entered.notify_one();
                self.gate.acquire().await.unwrap().forget();
            }
            let candidates: std::collections::HashSet<_> = candidates.iter().collect();
            Ok(Evidence {
                usage: Usage {
                    events: usage,
                    ..Usage::default()
                },
                visible: visible
                    .into_iter()
                    .filter(|(identity, _)| candidates.contains(identity))
                    .map(|(contribution, amount)| {
                        let mut usage = Usage::default();
                        if matches!(contribution, Contribution::Replay(_)) {
                            usage.replay_bytes_stored = amount;
                        } else {
                            usage.events = amount;
                        }
                        VisibleContribution {
                            contribution,
                            day: range.start,
                            usage,
                        }
                    })
                    .collect(),
            })
        })
    }
}

struct Fixture {
    evaluator: Arc<Evaluator>,
    data: Arc<Data>,
    clock: Arc<TestClock>,
    project: Uuid,
}

fn fixture(clock: &str, events: Option<u64>) -> Fixture {
    let clock = Arc::new(TestClock::at(clock));
    let data = Arc::new(Data {
        content: Mutex::new(Content {
            quota: Quota {
                events,
                ..Quota::default()
            },
            ..Content::default()
        }),
        gate: Semaphore::new(0),
        entered: Notify::new(),
        blocking: AtomicBool::new(false),
    });
    Fixture {
        evaluator: Arc::new(Evaluator::new(data.clone(), clock.clone())),
        data,
        clock,
        project: Uuid::new_v4(),
    }
}

fn events(fixture: &Fixture, amount: u64) -> Charge {
    Charge::at(
        Contribution::Event(Uuid::new_v4()),
        Fingerprint::of(b"record"),
        fixture.clock.now(),
        Counters {
            events: amount,
            ..Counters::default()
        },
    )
}

fn request() -> RequestId {
    RequestId::Batch(Uuid::new_v4().to_string())
}

impl Fixture {
    async fn admit(
        &self,
        request: RequestId,
        payload: &[u8],
        charges: Vec<Charge>,
    ) -> anyhow::Result<Decision> {
        self.evaluator
            .admit(
                self.project,
                "p",
                request,
                Fingerprint::of(payload),
                charges,
            )
            .await
    }

    async fn refresh(&self) {
        self.evaluator.refresh(self.project, "p").await.unwrap();
    }

    async fn set_quota(&self, events: Option<u64>) {
        self.data.content.lock().await.quota.events = events;
    }

    async fn set_evidence(&self, usage: u64, visible: Vec<(Contribution, u64)>) {
        let mut content = self.data.content.lock().await;
        content.usage = usage;
        content.visible = visible;
    }
}

#[tokio::test]
async fn concurrent_admission_is_additive_and_serialized() {
    let fixture = fixture(DAY, Some(10));
    let project = fixture.project;
    let mut jobs = Vec::new();
    for _ in 0..20 {
        let evaluator = fixture.evaluator.clone();
        let charge = events(&fixture, 1);
        jobs.push(tokio::spawn(async move {
            evaluator
                .admit(
                    project,
                    "p",
                    // Every task is its own request, as a distinct batch is.
                    RequestId::Batch(Uuid::new_v4().to_string()),
                    Fingerprint::of(b"batch"),
                    vec![charge],
                )
                .await
                .unwrap()
        }));
    }
    let mut accepted = 0;
    for job in jobs {
        accepted += usize::from(job.await.unwrap() == Decision::Accepted);
    }
    assert_eq!(accepted, 10, "the cap is never exceeded and is filled");

    let request = request();
    let charge = events(&fixture, 1);
    assert_eq!(
        fixture
            .admit(request.clone(), b"batch", vec![charge.clone()])
            .await
            .unwrap(),
        Decision::Rejected
    );
    assert_eq!(
        fixture
            .admit(request.clone(), b"batch", vec![charge.clone()])
            .await
            .unwrap(),
        Decision::Rejected,
        "a retry is decided identically"
    );
    assert!(
        fixture
            .admit(request, b"different batch", vec![charge])
            .await
            .is_err(),
        "the same request id with different bytes is a conflict"
    );
}

#[tokio::test]
async fn refresh_keeps_reservations_accepted_while_it_reads() {
    let fixture = fixture(DAY, Some(10));
    let a = events(&fixture, 6);
    assert_eq!(
        fixture.admit(request(), b"a", vec![a]).await.unwrap(),
        Decision::Accepted
    );

    fixture.data.blocking.store(true, Ordering::SeqCst);
    let refresh = {
        let evaluator = fixture.evaluator.clone();
        let project = fixture.project;
        tokio::spawn(async move { evaluator.refresh(project, "p").await.unwrap() })
    };
    fixture.data.entered.notified().await;
    // The snapshot the refresh froze contains no local contributions.
    let b = events(&fixture, 4);
    assert_eq!(
        fixture.admit(request(), b"b", vec![b]).await.unwrap(),
        Decision::Accepted
    );
    fixture.data.blocking.store(false, Ordering::SeqCst);
    fixture.data.gate.add_permits(1);
    refresh.await.unwrap();

    // 6 + 4 fill the cap; the reservation accepted during the refresh kept
    // its full residual instead of being reset to the frozen snapshot.
    assert_eq!(
        fixture
            .admit(request(), b"c", vec![events(&fixture, 1)])
            .await
            .unwrap(),
        Decision::Rejected
    );
}

#[tokio::test]
async fn partial_visibility_does_not_double_count_or_retire() {
    let fixture = fixture(DAY, Some(10));
    let a = events(&fixture, 6);
    let b = events(&fixture, 4);
    assert_eq!(
        fixture
            .admit(request(), b"ab", vec![a.clone(), b.clone()])
            .await
            .unwrap(),
        Decision::Accepted
    );

    // `a` is fully visible and one more record came from another replica.
    // `b` is not visible: unrelated usage must not retire its 4.
    fixture.set_evidence(7, vec![(a.identity.clone(), 6)]).await;
    fixture.refresh().await;
    assert_eq!(
        fixture
            .admit(request(), b"x", vec![events(&fixture, 1)])
            .await
            .unwrap(),
        Decision::Rejected
    );

    // Full visibility: the baseline already counts both, so the residual is
    // zero and nothing is charged twice.
    fixture
        .set_evidence(10, vec![(a.identity.clone(), 6), (b.identity.clone(), 4)])
        .await;
    fixture.refresh().await;
    assert_eq!(
        fixture
            .admit(request(), b"retry-a", vec![a.clone()])
            .await
            .unwrap(),
        Decision::Accepted,
        "a visible contribution retried under its identity is not charged"
    );
    let mut changed = a;
    changed.amount.events = 7;
    assert!(
        fixture
            .admit(request(), b"retry-a", vec![changed])
            .await
            .is_err(),
        "identities survive visibility and still detect payload conflicts"
    );
    assert_eq!(
        fixture
            .admit(request(), b"y", vec![events(&fixture, 1)])
            .await
            .unwrap(),
        Decision::Rejected
    );

    // Raising the limit is visible after the cache expires.
    fixture.set_quota(Some(11)).await;
    fixture.clock.advance(Duration::seconds(60));
    assert_eq!(
        fixture
            .admit(request(), b"z", vec![events(&fixture, 1)])
            .await
            .unwrap(),
        Decision::Accepted
    );
}

#[tokio::test]
async fn limits_rollover_and_late_record_days() {
    let fixture = fixture(DAY, Some(5));
    assert_eq!(
        fixture
            .admit(request(), b"today", vec![events(&fixture, 5)])
            .await
            .unwrap(),
        Decision::Accepted
    );
    // A late record is charged to its own retained day, not to today.
    let late = Charge::at(
        Contribution::Event(Uuid::new_v4()),
        Fingerprint::of(b"late"),
        fixture.clock.now() - Duration::days(1),
        Counters {
            events: 1,
            ..Counters::default()
        },
    );
    assert_eq!(
        fixture.admit(request(), b"late", vec![late]).await.unwrap(),
        Decision::Accepted
    );
    assert_eq!(
        fixture
            .admit(request(), b"one-more", vec![events(&fixture, 1)])
            .await
            .unwrap(),
        Decision::Rejected
    );

    // Lowering a limit does not revoke an accepted reservation; new
    // admissions are refused and the projected day stays over the new cap.
    fixture.set_quota(Some(3)).await;
    fixture.clock.advance(Duration::seconds(60));
    assert_eq!(
        fixture
            .admit(request(), b"lowered", vec![events(&fixture, 1)])
            .await
            .unwrap(),
        Decision::Rejected
    );
    let (quota, projected) = fixture
        .evaluator
        .projected(fixture.project, "p")
        .await
        .unwrap();
    assert_eq!(quota.events, Some(3));
    assert_eq!(projected.events, 5);

    // NULL is unlimited, picked up by the next refresh.
    fixture.set_quota(None).await;
    fixture.clock.advance(Duration::seconds(60));
    assert_eq!(
        fixture
            .admit(request(), b"unlimited", vec![events(&fixture, 1000)])
            .await
            .unwrap(),
        Decision::Accepted
    );

    // UTC rollover: the new day starts empty; the previous day's reservations
    // do not count against it, and records dated before it keep charging it.
    fixture.set_quota(Some(5)).await;
    fixture.clock.advance(Duration::hours(12));
    assert_eq!(
        fixture
            .admit(request(), b"new-day", vec![events(&fixture, 5)])
            .await
            .unwrap(),
        Decision::Accepted
    );
    assert_eq!(
        fixture
            .admit(request(), b"new-day-2", vec![events(&fixture, 1)])
            .await
            .unwrap(),
        Decision::Rejected
    );
}

#[tokio::test]
async fn partial_publication_and_terminal_failures() {
    let fixture = fixture(DAY, Some(10));
    let a = events(&fixture, 6);
    let b = events(&fixture, 4);
    let original = request();
    assert_eq!(
        fixture
            .admit(original.clone(), b"ab", vec![a.clone(), b.clone()])
            .await
            .unwrap(),
        Decision::Accepted
    );
    fixture
        .evaluator
        .finish(fixture.project, "p", &a.identity, a.day, Outcome::Ambiguous)
        .await
        .unwrap();
    assert!(
        fixture
            .evaluator
            .finish(
                fixture.project,
                "p",
                &a.identity,
                a.day,
                Outcome::DefiniteFailure
            )
            .await
            .is_err(),
        "an attempted publish cannot become a definite failure"
    );
    fixture
        .evaluator
        .finish(
            fixture.project,
            "p",
            &b.identity,
            b.day,
            Outcome::DefiniteFailure,
        )
        .await
        .unwrap();
    fixture
        .evaluator
        .finish(
            fixture.project,
            "p",
            &b.identity,
            b.day,
            Outcome::DefiniteFailure,
        )
        .await
        .unwrap();
    assert!(
        !fixture
            .evaluator
            .publishable(fixture.project, "p", &b.identity, b.day)
            .await
    );
    assert!(
        fixture
            .evaluator
            .publishable(fixture.project, "p", &a.identity, a.day)
            .await
    );
    assert!(
        fixture
            .evaluator
            .finish(fixture.project, "p", &b.identity, b.day, Outcome::Published,)
            .await
            .is_err()
    );
    assert!(
        fixture
            .evaluator
            .finish(
                fixture.project,
                "p",
                &Contribution::Event(Uuid::new_v4()),
                a.day,
                Outcome::Published
            )
            .await
            .is_err()
    );

    // The definite failure released `b`'s 4; the ambiguous 6 still counts.
    assert_eq!(
        fixture
            .admit(request(), b"c", vec![events(&fixture, 4)])
            .await
            .unwrap(),
        Decision::Accepted
    );
    assert_eq!(
        fixture
            .admit(request(), b"d", vec![events(&fixture, 1)])
            .await
            .unwrap(),
        Decision::Rejected
    );

    // A stable retry of an accepted request is accepted but cannot make the
    // failed contribution publishable.
    assert_eq!(
        fixture
            .admit(original, b"ab", vec![a, b.clone()])
            .await
            .unwrap(),
        Decision::Accepted
    );
    assert!(
        !fixture
            .evaluator
            .publishable(fixture.project, "p", &b.identity, b.day)
            .await
    );
}

#[tokio::test]
async fn rejected_requests_may_degrade_but_never_grow() {
    let fixture = fixture(DAY, Some(4));
    let filler = events(&fixture, 4);
    assert_eq!(
        fixture
            .admit(request(), b"filler", vec![filler.clone()])
            .await
            .unwrap(),
        Decision::Accepted
    );
    let request = request();
    let x = events(&fixture, 1);
    let y = events(&fixture, 1);
    assert_eq!(
        fixture
            .admit(request.clone(), b"xy", vec![x.clone(), y.clone()])
            .await
            .unwrap(),
        Decision::Rejected
    );
    assert!(
        fixture
            .admit(
                request.clone(),
                b"xy",
                vec![x.clone(), y, events(&fixture, 1)]
            )
            .await
            .is_err(),
        "a degraded retry cannot add a contribution"
    );
    let mut changed = x.clone();
    changed.amount.events = 2;
    assert!(
        fixture
            .admit(request.clone(), b"xy", vec![changed])
            .await
            .is_err(),
        "a degraded retry cannot change a contribution"
    );

    // Releasing the filler leaves room for the events channel only.
    fixture
        .evaluator
        .finish(
            fixture.project,
            "p",
            &filler.identity,
            filler.day,
            Outcome::DefiniteFailure,
        )
        .await
        .unwrap();
    assert_eq!(
        fixture
            .admit(request.clone(), b"xy", vec![x.clone()])
            .await
            .unwrap(),
        Decision::Accepted
    );
    assert!(
        fixture
            .admit(request, b"xy", vec![x, events(&fixture, 1)])
            .await
            .is_err(),
        "an accepted request keeps exactly the admitted contributions"
    );
}

#[tokio::test]
async fn replay_retry_shrinks_to_proven_ownership_but_never_grows() {
    let fixture = fixture(DAY, None);
    let charge = |bytes: u64| {
        Charge::at(
            Contribution::Replay("project/session/chunk".into()),
            Fingerprint::of(b"chunk"),
            fixture.clock.now(),
            Counters {
                replay_bytes: bytes,
                ..Counters::default()
            },
        )
    };
    let request = request();
    assert_eq!(
        fixture
            .admit(request.clone(), b"chunk", vec![charge(400)])
            .await
            .unwrap(),
        Decision::Accepted
    );
    // A shared asset won by another chunk shrinks a retry before settlement,
    // but the reservation keeps the pre-storage upper bound.
    assert_eq!(
        fixture
            .admit(request.clone(), b"chunk", vec![charge(100)])
            .await
            .unwrap(),
        Decision::Accepted
    );
    assert!(
        fixture
            .admit(
                request.clone(),
                b"chunk",
                vec![Charge::at(
                    Contribution::Replay("project/session/chunk".into()),
                    Fingerprint::of(b"another chunk"),
                    fixture.clock.now(),
                    Counters {
                        replay_bytes: 50,
                        ..Counters::default()
                    },
                )]
            )
            .await
            .is_err(),
        "a shrunk retry cannot change its contribution payload"
    );
    assert_eq!(
        fixture
            .evaluator
            .projected(fixture.project, "p")
            .await
            .unwrap()
            .1
            .replay_bytes_stored,
        400
    );
    assert!(
        fixture
            .admit(request.clone(), b"chunk", vec![charge(500)])
            .await
            .is_err(),
        "a replay retry cannot grow its upper bound"
    );
    fixture
        .evaluator
        .settle_replay(fixture.project, "p", &charge(400), 100)
        .await
        .unwrap();
    assert_eq!(
        fixture
            .admit(request.clone(), b"chunk", vec![charge(100)])
            .await
            .unwrap(),
        Decision::Accepted
    );
    assert!(
        fixture
            .admit(request, b"chunk", vec![charge(101)])
            .await
            .is_err(),
        "a replay retry cannot grow past its settled reservation"
    );
}

#[tokio::test]
async fn retention_bounds_memory_and_is_the_documented_retry_scope() {
    let fixture = fixture(DAY, Some(1));
    let a = events(&fixture, 1);
    let request = request();
    assert_eq!(
        fixture
            .admit(request.clone(), b"a", vec![a.clone()])
            .await
            .unwrap(),
        Decision::Accepted
    );
    // 47 h later the decision and identity are still remembered, so the retry
    // returns the stored acceptance even though the old day is now full.
    fixture.clock.advance(Duration::hours(47));
    fixture.refresh().await;
    assert_eq!(
        fixture
            .admit(request.clone(), b"a", vec![a.clone()])
            .await
            .unwrap(),
        Decision::Accepted
    );
    // Past the window the ledger forgets the request and the batch identity
    // and re-charges that old day on top of its durable total. A batch that old
    // is dropped by normalization before admission, so only a manual
    // re-admission can observe this bound.
    fixture.clock.advance(Duration::hours(26));
    fixture.set_evidence(1, vec![(a.identity.clone(), 1)]).await;
    fixture.refresh().await;
    assert_eq!(
        fixture.admit(request, b"a", vec![a]).await.unwrap(),
        Decision::Rejected
    );
}

#[tokio::test]
async fn pruned_batch_residual_releases_a_day_replay_still_uses() {
    let fixture = fixture(DAY, Some(1));
    fixture.data.content.lock().await.quota.replay_bytes_stored = Some(100);
    let batch = events(&fixture, 1);
    let old_day = "2026-10-27T12:00:00Z".parse().unwrap();
    let replay = Charge::at(
        Contribution::Replay("project/session/old".into()),
        Fingerprint::of(b"old-chunk"),
        old_day,
        Counters {
            replay_bytes: 100,
            ..Counters::default()
        },
    );
    assert_eq!(
        fixture
            .admit(request(), b"batch", vec![batch])
            .await
            .unwrap(),
        Decision::Accepted
    );
    assert_eq!(
        fixture
            .admit(request(), b"replay", vec![replay])
            .await
            .unwrap(),
        Decision::Accepted
    );
    // Noon on charge-day+3: the batch reservation is past day+2, the replay is not.
    fixture.clock.advance(Duration::hours(73));
    let mut fresh = events(&fixture, 1);
    fresh.day = old_day.date_naive();
    assert_eq!(
        fixture
            .admit(request(), b"fresh", vec![fresh])
            .await
            .unwrap(),
        Decision::Accepted,
        "a dropped batch reservation must not keep consuming its day"
    );
    let another = Charge::at(
        Contribution::Replay("project/session/new".into()),
        Fingerprint::of(b"new-chunk"),
        old_day,
        Counters {
            replay_bytes: 1,
            ..Counters::default()
        },
    );
    assert_eq!(
        fixture
            .admit(request(), b"another", vec![another])
            .await
            .unwrap(),
        Decision::Rejected,
        "a replay reservation on that day still consumes the cap"
    );
}

#[tokio::test]
async fn rejected_variant_stays_rejected_after_capacity_changes() {
    let f = fixture(DAY, Some(1));
    let a = events(&f, 1);
    let b = events(&f, 1);
    let id = request();
    assert_eq!(
        f.admit(request(), b"a", vec![a.clone()]).await.unwrap(),
        Decision::Accepted
    );
    assert_eq!(
        f.admit(id.clone(), b"b", vec![b.clone()]).await.unwrap(),
        Decision::Rejected
    );
    f.evaluator
        .finish(f.project, "p", &a.identity, a.day, Outcome::DefiniteFailure)
        .await
        .unwrap();
    f.set_quota(Some(100)).await;
    f.refresh().await;
    assert_eq!(
        f.admit(id, b"b", vec![b]).await.unwrap(),
        Decision::Rejected
    );
}

#[tokio::test]
async fn body_removal_keeps_network_record_and_rejection_history() {
    let f = fixture(DAY, None);
    f.data.content.lock().await.quota.network_body_bytes = Some(10);
    let full = Charge::at(
        Contribution::Network(Uuid::new_v4()),
        Fingerprint::of(b"logical-network"),
        f.clock.now(),
        Counters {
            network_bytes: 100,
            ..Counters::default()
        },
    );
    let stripped = full.clone().without_network_bodies();
    let id = request();
    assert_eq!(
        f.admit(id.clone(), b"network", vec![full.clone()])
            .await
            .unwrap(),
        Decision::Rejected
    );
    assert_eq!(
        f.admit(id.clone(), b"network", vec![stripped.clone()])
            .await
            .unwrap(),
        Decision::Accepted
    );
    assert!(
        f.evaluator
            .publishable(f.project, "p", &stripped.identity, stripped.day)
            .await
    );
    assert_eq!(
        f.admit(id, b"network", vec![full]).await.unwrap(),
        Decision::Rejected
    );
    assert_eq!(
        f.evaluator
            .projected(f.project, "p")
            .await
            .unwrap()
            .1
            .network_body_bytes,
        0
    );
}

#[tokio::test]
async fn moved_retry_keeps_independent_day_reservations() {
    let f = fixture(DAY, Some(1));
    let old = events(&f, 1);
    let id = request();
    assert_eq!(
        f.admit(id.clone(), b"record", vec![old.clone()])
            .await
            .unwrap(),
        Decision::Accepted
    );
    f.clock.advance(Duration::days(1));
    let mut moved = old.clone();
    moved.day = f.clock.now().date_naive();
    assert_eq!(
        f.admit(id.clone(), b"record", vec![moved.clone()])
            .await
            .unwrap(),
        Decision::Accepted
    );
    f.evaluator
        .finish(
            f.project,
            "p",
            &old.identity,
            old.day,
            Outcome::DefiniteFailure,
        )
        .await
        .unwrap();
    f.refresh().await;
    assert_eq!(
        f.evaluator
            .projected(f.project, "p")
            .await
            .unwrap()
            .1
            .events,
        1
    );
    assert!(
        f.evaluator
            .publishable(f.project, "p", &moved.identity, moved.day)
            .await
    );
    assert!(
        !f.evaluator
            .publishable(f.project, "p", &old.identity, old.day)
            .await
    );
    assert_eq!(
        f.admit(id, b"record", vec![moved]).await.unwrap(),
        Decision::Accepted
    );
    assert_eq!(
        f.admit(request(), b"other", vec![events(&f, 1)])
            .await
            .unwrap(),
        Decision::Rejected
    );
}

#[tokio::test]
async fn large_snapshot_reconciles_duplicate_amounts_and_reordered_retries() {
    let f = fixture(DAY, Some(50_000));
    let mut charges: Vec<_> = (0..25_000).map(|_| events(&f, 2)).collect();
    let id = request();
    assert_eq!(
        f.admit(id.clone(), b"large", charges.clone())
            .await
            .unwrap(),
        Decision::Accepted
    );
    let visible = charges
        .iter()
        .flat_map(|c| [(c.identity.clone(), 1), (c.identity.clone(), 1)])
        .collect();
    f.set_evidence(50_000, visible).await;
    f.refresh().await;
    assert_eq!(
        f.evaluator
            .projected(f.project, "p")
            .await
            .unwrap()
            .1
            .events,
        50_000
    );
    charges.reverse();
    assert_eq!(
        f.admit(id, b"large", charges).await.unwrap(),
        Decision::Accepted
    );
    assert_eq!(
        f.admit(request(), b"extra", vec![events(&f, 1)])
            .await
            .unwrap(),
        Decision::Rejected
    );
}

#[tokio::test]
async fn replay_retirement_requires_evidence_and_a_full_retry_window() {
    let f = fixture(DAY, None);
    let charge = |key: &str| {
        Charge::at(
            Contribution::Replay(key.to_owned()),
            Fingerprint::of(key.as_bytes()),
            f.clock.now(),
            Counters {
                replay_bytes: 100,
                ..Counters::default()
            },
        )
    };
    let complete = charge("complete");
    let partial = charge("partial");
    let retry = charge("retry");
    let lost = charge("lost-ack");
    let retry_id = RequestId::Replay(Uuid::new_v4());
    for c in [&complete, &partial, &retry, &lost] {
        let id = if c == &retry {
            retry_id.clone()
        } else {
            RequestId::Replay(Uuid::new_v4())
        };
        f.admit(id, b"chunk", vec![c.clone()]).await.unwrap();
        let outcome = if c == &lost {
            Outcome::Ambiguous
        } else {
            Outcome::Published
        };
        f.evaluator
            .finish(f.project, "p", &c.identity, c.day, outcome)
            .await
            .unwrap();
    }
    f.set_evidence(
        0,
        vec![
            (complete.identity.clone(), 100),
            (partial.identity.clone(), 99),
            (retry.identity.clone(), 100),
            (lost.identity.clone(), 100),
        ],
    )
    .await;
    f.clock.advance(Duration::hours(47));
    f.refresh().await;
    assert!(
        f.evaluator
            .publishable(f.project, "p", &complete.identity, complete.day)
            .await
    );
    f.admit(retry_id, b"chunk", vec![retry.clone()])
        .await
        .unwrap();
    f.clock.advance(Duration::hours(1));
    f.refresh().await;
    for c in [&complete, &lost] {
        assert!(
            !f.evaluator
                .publishable(f.project, "p", &c.identity, c.day)
                .await
        );
    }
    for c in [&partial, &retry] {
        assert!(
            f.evaluator
                .publishable(f.project, "p", &c.identity, c.day)
                .await
        );
    }
    f.clock.advance(Duration::days(3));
    f.refresh().await;
    assert!(
        !f.evaluator
            .publishable(f.project, "p", &retry.identity, retry.day)
            .await
    );
    assert!(
        f.evaluator
            .publishable(f.project, "p", &partial.identity, partial.day)
            .await
    );
    f.set_evidence(0, vec![(partial.identity.clone(), 100)])
        .await;
    f.refresh().await;
    assert!(
        !f.evaluator
            .publishable(f.project, "p", &partial.identity, partial.day)
            .await
    );
    // A removed reservation must also leave the secondary index.
    assert_eq!(
        f.admit(request(), b"new", vec![charge("complete")])
            .await
            .unwrap(),
        Decision::Accepted
    );
}

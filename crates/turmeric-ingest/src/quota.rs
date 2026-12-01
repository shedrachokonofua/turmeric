//! Additive daily-quota admission, shared by the batch and replay endpoints.
//!
//! The normative invariants and overshoot bounds are in `docs/spec.md` §7.
//! In short: one decision lock per project, a 60-second settings/usage cache,
//! reservations retained until durable evidence proves visibility, and a
//! refresh that freezes identities and generations before its reads and
//! installs the new baseline atomically.
//!
//! Decisions are stable per exact charge variant for [`RETENTION`]. Logical
//! fingerprints exclude attempt-dependent timestamp correction and body
//! stripping. Rejected requests may try subsets or body-free network
//! projections, each with its own retained decision. Day moves reserve a new
//! identity/day pair without cancelling potentially published old attempts.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use anyhow::{Result, bail, ensure};
use chrono::{DateTime, Days, Duration, NaiveDate, Utc};
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, RwLock};
use turmeric_protocol::usage::{Contribution, DayRange, Evidence, Quota, Usage};
pub use turmeric_protocol::usage::{ReadFuture, Source};
use uuid::Uuid;

/// Settings and usage are reused for at most this long. A refresh slower than
/// this simply replaces the baseline again on the next decision.
pub const CACHE_TTL: Duration = Duration::seconds(60);

/// Request variant decisions are retained for 48 hours. Batch identity/day
/// reservations survive through charge day + 2; replay reservations survive
/// for the process lifetime.
pub const RETENTION: Duration = Duration::hours(48);

/// The only time source. Tests inject it; production uses [`UtcClock`].
pub trait Clock: Send + Sync {
    fn now(&self) -> DateTime<Utc>;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct UtcClock;

impl Clock for UtcClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

/// An in-memory [`Source`]: every project is unlimited and recorded usage is
/// empty. Tests install it on the real [`Evaluator`] so the production
/// admission path runs without Postgres or ClickHouse.
#[derive(Debug, Clone, Copy, Default)]
pub struct Unlimited;

impl Source for Unlimited {
    fn settings(&self, _project: Uuid) -> ReadFuture<'_, Quota> {
        Box::pin(async { Ok(Quota::default()) })
    }

    fn evidence<'a>(
        &'a self,
        _ch_project: &'a str,
        _range: DayRange,
        _candidates: &'a [Contribution],
    ) -> ReadFuture<'a, Evidence> {
        Box::pin(async {
            Ok(Evidence {
                usage: Usage::default(),
                visible: vec![],
            })
        })
    }
}

/// The identity a client retries with. Batch ids are SDK-generated UUIDs,
/// checked to be header-safe at ingest; replay chunk ids are UUIDs.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum RequestId {
    Batch(String),
    Replay(Uuid),
}

/// SHA-256 of stable logical input after redaction, before body stripping,
/// attempt-dependent timestamp correction, encryption or serialization.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Fingerprint([u8; 32]);

impl Fingerprint {
    pub fn of(bytes: &[u8]) -> Self {
        Self(Sha256::digest(bytes).into())
    }
}

/// One contribution's quota charge on the UTC day its retained timestamp
/// belongs to. `day` must come from the retained record time (or a replay
/// chunk's `first_ts`), never from the receipt time.
/// A charge's identity is the logical contribution: identity, payload, day
/// and amount. `retained_ts` is the record time that produced `day`, and
/// `client_ts` is that attempt's raw record time. Both are kept so a matching
/// retry republishes the record with its first attempt's timestamps; they
/// move with the delivery's receipt skew, so they are outside equality and
/// hashing. The evaluator matches a retry against the charge variants it
/// decided, and a retry can only reproduce the logical charge.
#[derive(Debug, Clone)]
pub struct Charge {
    pub identity: Contribution,
    pub payload: Fingerprint,
    pub day: NaiveDate,
    /// The retained record time `day` came from. Batch retries keep it when
    /// their record metadata has expired or been evicted; replay charges do
    /// not need it. Never part of the logical charge.
    pub retained_ts: Option<DateTime<Utc>>,
    /// The first attempt's raw `client_ts`. A matching retry reuses it so the
    /// stored timestamp columns do not move when only the logical
    /// fingerprint is checked. Never part of the logical charge.
    pub client_ts: Option<DateTime<Utc>>,
    pub amount: Counters,
}

impl PartialEq for Charge {
    fn eq(&self, other: &Self) -> bool {
        self.identity == other.identity
            && self.payload == other.payload
            && self.day == other.day
            && self.amount == other.amount
    }
}

impl Eq for Charge {}

impl std::hash::Hash for Charge {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.identity.hash(state);
        self.payload.hash(state);
        self.day.hash(state);
        self.amount.hash(state);
    }
}

impl Charge {
    /// Remove bodies while retaining the network record and logical fingerprint.
    pub fn without_network_bodies(mut self) -> Self {
        self.amount.network_bytes = 0;
        self
    }

    fn same_record(&self, other: &Self) -> bool {
        self.identity == other.identity && self.payload == other.payload
    }

    fn projection_of(&self, other: &Self) -> bool {
        self.same_record(other)
            && (self.amount == other.amount
                || (matches!(self.identity, Contribution::Network(_))
                    && self.amount.network_bytes == 0
                    && Counters {
                        network_bytes: other.amount.network_bytes,
                        ..self.amount
                    } == other.amount))
    }

    /// A replay upper bound covers assets that were absent before storage.
    /// A retry that finds one owned elsewhere may lower the amount; growth or
    /// any other counter change is still a conflict.
    fn replay_recovery_of(&self, other: &Self) -> bool {
        matches!(self.identity, Contribution::Replay(_))
            && self.same_record(other)
            && self.amount.replay_bytes <= other.amount.replay_bytes
            && Counters {
                replay_bytes: other.amount.replay_bytes,
                ..self.amount
            } == other.amount
    }

    pub fn at(
        identity: Contribution,
        payload: Fingerprint,
        retained_ts: DateTime<Utc>,
        amount: Counters,
    ) -> Self {
        Self {
            identity,
            payload,
            day: retained_ts.date_naive(),
            retained_ts: Some(retained_ts),
            client_ts: None,
            amount,
        }
    }
}

/// The four limited dimensions. Sessions, vitals and diagnostic record counts
/// are reported by `usage` but are not admission quotas.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Counters {
    pub events: u64,
    pub replay_bytes: u64,
    pub network_bytes: u64,
    pub console: u64,
}

impl Counters {
    fn from_usage(usage: &Usage) -> Self {
        Self {
            events: usage.events,
            replay_bytes: usage.replay_bytes_stored,
            network_bytes: usage.network_body_bytes,
            console: usage.console_records,
        }
    }

    fn add(self, other: Self) -> Result<Self> {
        let add = |a: u64, b: u64| {
            a.checked_add(b)
                .ok_or_else(|| anyhow::anyhow!("quota counter overflow"))
        };
        Ok(Self {
            events: add(self.events, other.events)?,
            replay_bytes: add(self.replay_bytes, other.replay_bytes)?,
            network_bytes: add(self.network_bytes, other.network_bytes)?,
            console: add(self.console, other.console)?,
        })
    }

    /// `max(reserved - visible, 0)` per dimension. `saturating_sub` keeps a
    /// larger durable amount (another replica, a coalesced count) from
    /// producing a negative residual.
    fn residual(self, visible: Self) -> Self {
        Self {
            events: self.events.saturating_sub(visible.events),
            replay_bytes: self.replay_bytes.saturating_sub(visible.replay_bytes),
            network_bytes: self.network_bytes.saturating_sub(visible.network_bytes),
            console: self.console.saturating_sub(visible.console),
        }
    }

    fn fits(self, quota: Quota) -> bool {
        [
            (self.events, quota.events),
            (self.replay_bytes, quota.replay_bytes_stored),
            (self.network_bytes, quota.network_body_bytes),
            (self.console, quota.console_records),
        ]
        .into_iter()
        .all(|(amount, limit)| limit.is_none_or(|limit| amount <= limit))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    Accepted,
    Rejected,
}

/// Why a reservation exists or no longer needs to. `Ambiguous` covers an
/// interrupted publish: the reservation is kept because the contribution may
/// have been stored, so retiring it could double-admit the same records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Proven never published. Terminal: the identity must not be published.
    DefiniteFailure,
    /// Publication may have succeeded; keep the reservation.
    Ambiguous,
    Published,
}

struct Reservation {
    charge: Charge,
    /// `max(amount - visible, 0)`; zero for a definite failure.
    residual: Counters,
    outcome: Option<Outcome>,
    /// Refresh only installs results for generations it froze, so a
    /// reservation accepted during that refresh keeps its full residual.
    generation: u64,
}

struct Request {
    payload: Fingerprint,
    charges: Vec<Charge>,
    decisions: Vec<(Vec<Charge>, Decision)>,
    seen_at: DateTime<Utc>,
}

#[derive(Default)]
struct State {
    quota: Quota,
    loaded: Option<DateTime<Utc>>,
    baseline: HashMap<NaiveDate, Counters>,
    reservations: HashMap<(Contribution, NaiveDate), Reservation>,
    /// Every day each identity holds a reservation on. Admission checks an
    /// incoming identity against its own reservations only; scanning the flat
    /// map instead made the check cost grow with the retained workload, so a
    /// 200-batch burst spent seconds of ingest CPU on the last batches.
    reservation_days: HashMap<Contribution, Vec<NaiveDate>>,
    /// Sum of `reservations[*].residual`, maintained at every residual change
    /// so admission does not scan the retained set.
    reserved: HashMap<NaiveDate, Counters>,
    requests: HashMap<RequestId, Request>,
    generation: u64,
}

#[derive(Default)]
struct Project {
    state: Mutex<State>,
    /// Serializes refreshes so concurrent misses perform one read.
    refresh: Mutex<()>,
}

/// Process-local admission state for every project this replica serves.
/// One instance per ingest process; there is no cross-process coordination,
/// so replicas can each admit up to a cap until evidence reaches them.
pub struct Evaluator {
    source: Arc<dyn Source>,
    clock: Arc<dyn Clock>,
    projects: RwLock<HashMap<(Uuid, String), Arc<Project>>>,
}

impl Evaluator {
    pub fn new(source: Arc<dyn Source>, clock: Arc<dyn Clock>) -> Self {
        Self {
            source,
            clock,
            projects: RwLock::new(HashMap::new()),
        }
    }

    async fn project(&self, id: Uuid, ch_project: &str) -> Arc<Project> {
        let key = (id, ch_project.to_owned());
        if let Some(project) = self.projects.read().await.get(&key) {
            return project.clone();
        }
        let project = Arc::new(Project::default());
        self.projects
            .write()
            .await
            .entry(key)
            .or_insert(project)
            .clone()
    }

    /// Reloads settings and the days this process is accountable for: the
    /// three-day late-record window and every day with a retained
    /// reservation. Admission also refreshes on a miss or expiry; this entry
    /// point is for an explicit background warm.
    pub async fn refresh(&self, id: Uuid, ch_project: &str) -> Result<()> {
        let project = self.project(id, ch_project).await;
        let _refresh = project.refresh.lock().await;
        self.load(&project, id, ch_project, &[]).await
    }

    /// Reads one settings value and one evidence snapshot per day, then
    /// installs all of them under a single state lock. A failed read leaves
    /// the previous baseline and settings in place.
    async fn load(
        &self,
        project: &Project,
        id: Uuid,
        ch_project: &str,
        extra_days: &[NaiveDate],
    ) -> Result<()> {
        let started = self.clock.now();
        // Read the three-day late-record window, the days this admission
        // needs and the days of retained reservations. Never every cached day:
        // that would grow with process lifetime.
        let mut days: HashSet<NaiveDate> = (0..=2)
            .filter_map(|days_ago| started.date_naive().checked_sub_days(Days::new(days_ago)))
            .collect();
        days.extend(extra_days.iter().copied());
        let frozen = {
            let state = project.state.lock().await;
            // Freeze identities and generations before the reads: results for
            // a reservation accepted meanwhile must not be installed.
            let frozen = state
                .reservations
                .iter()
                .map(|(key, reservation)| Frozen {
                    key: key.clone(),
                    day: reservation.charge.day,
                    generation: reservation.generation,
                })
                .collect::<Vec<_>>();
            days.extend(frozen.iter().map(|frozen| frozen.day));
            frozen
        };
        let days = days.into_iter().collect::<Vec<_>>();
        let quota = self.source.settings(id).await?;
        let mut snapshots = Vec::with_capacity(days.len());
        for day in days {
            let candidates = frozen
                .iter()
                .filter(|frozen| frozen.day == day)
                .map(|frozen| frozen.key.0.clone())
                .collect::<Vec<_>>();
            let end = day
                .succ_opt()
                .ok_or_else(|| anyhow::anyhow!("day range overflow"))?;
            let evidence = self
                .source
                .evidence(ch_project, DayRange { start: day, end }, &candidates)
                .await?;
            snapshots.push((day, evidence));
        }
        let loaded = snapshots.iter().map(|(day, _)| *day).collect();
        let mut state = project.state.lock().await;
        for (day, evidence) in snapshots {
            state
                .baseline
                .insert(day, Counters::from_usage(&evidence.usage));
            for frozen in frozen.iter().filter(|frozen| frozen.day == day) {
                let Some(reservation) = state.reservations.get_mut(&frozen.key) else {
                    continue;
                };
                // A reservation accepted after the freeze already holds its
                // full residual; this snapshot cannot retire it.
                if reservation.generation != frozen.generation {
                    continue;
                }
                // A contribution is only subtracted where it was charged;
                // evidence for another day leaves the reservation intact.
                let visible = evidence
                    .visible
                    .iter()
                    .filter(|visible| visible.day == day && visible.contribution == frozen.key.0)
                    .map(|visible| Counters::from_usage(&visible.usage))
                    .try_fold(Counters::default(), |total, amount| total.add(amount));
                let Ok(visible) = visible else {
                    continue;
                };
                let (previous, next) = {
                    let previous = reservation.residual;
                    reservation.residual = if reservation.outcome == Some(Outcome::DefiniteFailure)
                    {
                        Counters::default()
                    } else {
                        reservation.charge.amount.residual(visible)
                    };
                    (previous, reservation.residual)
                };
                state.retotal(frozen.key.1, previous, next);
            }
        }
        state.quota = quota;
        state.loaded = Some(started);
        state.prune(started, &loaded);
        Ok(())
    }

    /// All-or-nothing additive admission for one request's charge set.
    ///
    /// Identical charge variants keep their first decision. Rejected variants
    /// may drop records or strip network bodies; accepted projections may
    /// only change attribution days. Fingerprints identify logical input,
    /// not the attempt-dependent normalized timestamp or body projection.
    pub async fn admit(
        &self,
        id: Uuid,
        ch_project: &str,
        request: RequestId,
        payload: Fingerprint,
        charges: Vec<Charge>,
    ) -> Result<Decision> {
        let project = self.project(id, ch_project).await;
        loop {
            let mut state = project.state.lock().await;
            let now = self.clock.now();
            state
                .requests
                .retain(|_, request| now.signed_duration_since(request.seen_at) < RETENTION);
            if let Some(cutoff) = now.date_naive().checked_sub_days(Days::new(2)) {
                let removed = state
                    .reservations
                    .extract_if(|identity, reservation| {
                        !(matches!(identity.0, Contribution::Replay(_))
                            || reservation.charge.day >= cutoff)
                    })
                    .collect::<Vec<_>>();
                for (key, reservation) in removed {
                    state.forget_reservation(&key);
                    state.retotal(
                        reservation.charge.day,
                        reservation.residual,
                        Counters::default(),
                    );
                }
            }
            if let Some(known) = state.requests.get(&request) {
                ensure!(
                    known.payload == payload,
                    "request payload conflicts with its admitted payload"
                );
                // A retry recomputes replay bytes from HEAD: a shared asset
                // won by another chunk shrinks a charge that storage has not
                // settled yet. Growth stays a conflict, and the reservation
                // keeps the upper bound until storage settles exact ownership.
                ensure!(
                    charges.iter().all(|charge| known
                        .charges
                        .iter()
                        .any(|original| charge.projection_of(original)
                            || charge.replay_recovery_of(original))),
                    "a retry must not add or change logical contributions"
                );
                if let Some((_, decision)) = known
                    .decisions
                    .iter()
                    .find(|(variant, _)| *variant == charges)
                {
                    return Ok(*decision);
                }
                if let Some((accepted, _)) = known
                    .decisions
                    .iter()
                    .find(|(_, decision)| *decision == Decision::Accepted)
                {
                    ensure!(
                        accepted.len() == charges.len()
                            && charges.iter().all(|charge| accepted.iter().any(|old| {
                                charge.same_record(old)
                                    && (charge.amount == old.amount
                                        || charge.replay_recovery_of(old))
                            })),
                        "accepted request retried with different contributions"
                    );
                }
            }
            let mut seen = HashSet::new();
            for charge in &charges {
                ensure!(seen.insert(&charge.identity), "duplicate contribution");
                let Some(days) = state.reservation_days.get(&charge.identity) else {
                    continue;
                };
                for day in days {
                    let known = state
                        .reservations
                        .get(&(charge.identity.clone(), *day))
                        .ok_or_else(|| anyhow::anyhow!("reservation index out of sync"))?;
                    ensure!(
                        known.charge.same_record(charge)
                            && (known.charge.amount == charge.amount
                                || charge.replay_recovery_of(&known.charge)),
                        "contribution payload conflicts with its reservation"
                    );
                }
            }
            let now = self.clock.now();
            let missing_day = |state: &State, charges: &[Charge]| {
                charges
                    .iter()
                    .map(|charge| charge.day)
                    .chain(std::iter::once(now.date_naive()))
                    .any(|day| !state.baseline.contains_key(&day))
            };
            if !state.is_fresh(now) || missing_day(&state, &charges) {
                drop(state);
                let _refresh = project.refresh.lock().await;
                // Another waiter may already have refreshed while we queued.
                let state = project.state.lock().await;
                let stale = !state.is_fresh(now) || missing_day(&state, &charges);
                drop(state);
                if stale {
                    let days = charges.iter().map(|charge| charge.day).collect::<Vec<_>>();
                    self.load(&project, id, ch_project, &days).await?;
                }
                continue;
            }
            let mut totals = state.baseline.clone();
            for (day, residual) in &state.reserved {
                let total = totals.entry(*day).or_default();
                *total = total.add(*residual)?;
            }
            let mut affected = HashSet::new();
            for charge in &charges {
                if !state
                    .reservations
                    .contains_key(&(charge.identity.clone(), charge.day))
                {
                    let total = totals.entry(charge.day).or_default();
                    *total = total.add(charge.amount)?;
                    affected.insert(charge.day);
                }
            }
            let decision = if affected.iter().all(|day| {
                totals
                    .get(day)
                    .copied()
                    .unwrap_or_default()
                    .fits(state.quota)
            }) {
                Decision::Accepted
            } else {
                Decision::Rejected
            };
            if decision == Decision::Accepted {
                for charge in &charges {
                    if state
                        .reservations
                        .contains_key(&(charge.identity.clone(), charge.day))
                    {
                        continue;
                    }
                    state.generation = state
                        .generation
                        .checked_add(1)
                        .ok_or_else(|| anyhow::anyhow!("generation overflow"))?;
                    let generation = state.generation;
                    state
                        .reservation_days
                        .entry(charge.identity.clone())
                        .or_default()
                        .push(charge.day);
                    state.reservations.insert(
                        (charge.identity.clone(), charge.day),
                        Reservation {
                            charge: charge.clone(),
                            residual: charge.amount,
                            outcome: None,
                            generation,
                        },
                    );
                    state.retotal(charge.day, Counters::default(), charge.amount);
                }
            }
            if let Some(known) = state.requests.get_mut(&request) {
                known.decisions.push((charges, decision));
            } else {
                state.requests.insert(
                    request,
                    Request {
                        payload,
                        decisions: vec![(charges.clone(), decision)],
                        charges,
                        seen_at: now,
                    },
                );
            }
            return Ok(decision);
        }
    }

    /// Reduce a replay upper bound only after storage proves exact ownership.
    /// Keep the durable amount reserved even when index publication fails.
    pub async fn settle_replay(
        &self,
        id: Uuid,
        ch_project: &str,
        charge: &Charge,
        bytes: u64,
    ) -> Result<()> {
        ensure!(
            matches!(charge.identity, Contribution::Replay(_)),
            "not replay"
        );
        let project = self.project(id, ch_project).await;
        let mut state = project.state.lock().await;
        state.generation = state
            .generation
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("generation overflow"))?;
        let generation = state.generation;
        let reservation = state
            .reservations
            .get_mut(&(charge.identity.clone(), charge.day))
            .ok_or_else(|| anyhow::anyhow!("unknown reservation"))?;
        ensure!(
            reservation.charge.payload == charge.payload
                && bytes <= reservation.charge.amount.replay_bytes,
            "invalid replay settlement"
        );
        ensure!(
            reservation.outcome != Some(Outcome::DefiniteFailure),
            "replay cancelled"
        );
        let reduction = reservation.charge.amount.replay_bytes - bytes;
        reservation.charge.amount.replay_bytes = bytes;
        let (previous, next) = {
            let previous = reservation.residual;
            reservation.residual.replay_bytes =
                reservation.residual.replay_bytes.saturating_sub(reduction);
            reservation.generation = generation;
            (previous, reservation.residual)
        };
        state.retotal(charge.day, previous, next);
        Ok(())
    }

    /// Records one contribution/day's publication outcome. A moved retry
    /// never releases another day's residual. Mark PubAck-confirmed records
    /// `Published`, uncertain attempts `Ambiguous`, and only proven unattempted
    /// publications `DefiniteFailure`. `Published` is monotonic: a later
    /// attempt that lost its own acknowledgement cannot un-store data the
    /// first one proved stored, so `Ambiguous` never overwrites it.
    pub async fn finish(
        &self,
        id: Uuid,
        ch_project: &str,
        identity: &Contribution,
        day: NaiveDate,
        outcome: Outcome,
    ) -> Result<()> {
        let project = self.project(id, ch_project).await;
        let mut state = project.state.lock().await;
        let reservation = state
            .reservations
            .get_mut(&(identity.clone(), day))
            .ok_or_else(|| anyhow::anyhow!("unknown reservation"))?;
        match (reservation.outcome, outcome) {
            (Some(Outcome::DefiniteFailure), Outcome::DefiniteFailure) => return Ok(()),
            (Some(Outcome::DefiniteFailure), _) => {
                bail!("a definite failure cannot become a publication")
            }
            (Some(_), Outcome::DefiniteFailure) => {
                bail!("a publication attempt cannot become a definite failure")
            }
            // The channel's PubAck was observed; a retry that cannot prove its
            // own outcome must not erase that proof.
            (Some(Outcome::Published), Outcome::Ambiguous) => return Ok(()),
            _ => {}
        }
        let (previous, next) = {
            let previous = reservation.residual;
            reservation.outcome = Some(outcome);
            if outcome == Outcome::DefiniteFailure {
                reservation.residual = Counters::default();
            }
            (previous, reservation.residual)
        };
        state.retotal(day, previous, next);
        Ok(())
    }

    /// Same transition rules as [`Self::finish`], applied to every identity of
    /// one channel while the project lock is held once. A rejected transition
    /// changes none of them.
    pub async fn finish_channel(
        &self,
        id: Uuid,
        ch_project: &str,
        identities: &[(Contribution, NaiveDate)],
        outcome: Outcome,
    ) -> Result<()> {
        let project = self.project(id, ch_project).await;
        let mut state = project.state.lock().await;
        for (identity, day) in identities {
            let reservation = state
                .reservations
                .get(&(identity.clone(), *day))
                .ok_or_else(|| anyhow::anyhow!("unknown reservation"))?;
            match (reservation.outcome, outcome) {
                (Some(Outcome::DefiniteFailure), Outcome::DefiniteFailure) => {}
                (Some(Outcome::DefiniteFailure), _) => {
                    bail!("a definite failure cannot become a publication")
                }
                (Some(_), Outcome::DefiniteFailure) => {
                    bail!("a publication attempt cannot become a definite failure")
                }
                // `Published` is monotonic here too: a retry that lost its own
                // acknowledgement keeps the proof the first one recorded.
                (Some(Outcome::Published), Outcome::Ambiguous) => {}
                _ => {}
            }
        }
        for (identity, day) in identities {
            let reservation = state
                .reservations
                .get_mut(&(identity.clone(), *day))
                .ok_or_else(|| anyhow::anyhow!("unknown reservation"))?;
            if reservation.outcome == Some(Outcome::DefiniteFailure)
                || (reservation.outcome == Some(Outcome::Published)
                    && outcome == Outcome::Ambiguous)
            {
                continue;
            }
            let (previous, next) = {
                let previous = reservation.residual;
                reservation.outcome = Some(outcome);
                if outcome == Outcome::DefiniteFailure {
                    reservation.residual = Counters::default();
                }
                (previous, reservation.residual)
            };
            state.retotal(*day, previous, next);
        }
        Ok(())
    }

    /// Drops a reservation that provably never published, so a shredded
    /// first attempt does not pin a replay identity until restart. Replay
    /// reservations are otherwise never pruned; `DefiniteFailure` zeroed the
    /// residual but left the entry.
    pub(crate) async fn release(
        &self,
        id: Uuid,
        ch_project: &str,
        identity: &Contribution,
        day: NaiveDate,
    ) -> Result<()> {
        let project = self.project(id, ch_project).await;
        let mut state = project.state.lock().await;
        let key = (identity.clone(), day);
        let Some(reservation) = state.reservations.remove(&key) else {
            return Ok(());
        };
        if !matches!(reservation.outcome, None | Some(Outcome::DefiniteFailure)) {
            state.reservations.insert(key.clone(), reservation);
            bail!("a possibly published reservation cannot be released");
        }
        state.forget_reservation(&key);
        state.retotal(day, reservation.residual, Counters::default());
        Ok(())
    }

    /// Whether every identity may still be published. One lock for the channel.
    pub async fn channel_publishable(
        &self,
        id: Uuid,
        ch_project: &str,
        identities: &[(Contribution, NaiveDate)],
    ) -> bool {
        let project = self.project(id, ch_project).await;
        let state = project.state.lock().await;
        identities.iter().all(|(identity, day)| {
            state
                .reservations
                .get(&(identity.clone(), *day))
                .is_some_and(|reservation| reservation.outcome != Some(Outcome::DefiniteFailure))
        })
    }

    /// Whether every identity of one channel is PubAck-confirmed stored.
    ///
    /// A channel that reached `Published` needs no probe: its scoped message is
    /// in the stream, so a retry whose serialization has since grown past the
    /// cap counts it as landed even after the probe window has closed.
    pub async fn channel_stored(
        &self,
        id: Uuid,
        ch_project: &str,
        identities: &[(Contribution, NaiveDate)],
    ) -> bool {
        if identities.is_empty() {
            return false;
        }
        let project = self.project(id, ch_project).await;
        let state = project.state.lock().await;
        identities.iter().all(|(identity, day)| {
            state
                .reservations
                .get(&(identity.clone(), *day))
                .is_some_and(|reservation| reservation.outcome == Some(Outcome::Published))
        })
    }

    /// Whether a retry may publish this identity. A stable `Accepted` decision
    /// is not enough: a definite failure is terminal for the identity.
    pub async fn publishable(
        &self,
        id: Uuid,
        ch_project: &str,
        identity: &Contribution,
        day: NaiveDate,
    ) -> bool {
        let project = self.project(id, ch_project).await;
        project
            .state
            .lock()
            .await
            .reservations
            .get(&(identity.clone(), day))
            .is_some_and(|reservation| reservation.outcome != Some(Outcome::DefiniteFailure))
    }

    #[cfg(test)]
    pub(crate) async fn debug_reservations(&self, id: Uuid, ch_project: &str) -> usize {
        let project = self.project(id, ch_project).await;
        project.state.lock().await.reservations.len()
    }

    /// The reservation a retry must keep when its retained record metadata is
    /// gone. The day is the evaluator's own index, not a caller guess: a
    /// record retained on day D is still reserved there on day D+2.
    pub(crate) async fn retained_reservation(
        &self,
        id: Uuid,
        ch_project: &str,
        identity: &Contribution,
        payload: Fingerprint,
    ) -> Option<Charge> {
        let project = self.project(id, ch_project).await;
        let state = project.state.lock().await;
        let days = state.reservation_days.get(identity)?;
        days.iter().find_map(|day| {
            let reservation = state.reservations.get(&(identity.clone(), *day))?;
            (reservation.charge.payload == payload).then(|| reservation.charge.clone())
        })
    }

    /// The recorded outcome of one contribution/day. The replay store uses it
    /// to distinguish a first publish attempt, which a shred can prove
    /// unattempted, from a retry whose earlier attempt may have published.
    pub(crate) async fn reservation_outcome(
        &self,
        id: Uuid,
        ch_project: &str,
        identity: &Contribution,
        day: NaiveDate,
    ) -> Option<Outcome> {
        let project = self.project(id, ch_project).await;
        let state = project.state.lock().await;
        state
            .reservations
            .get(&(identity.clone(), day))
            .and_then(|reservation| reservation.outcome)
    }

    /// The charge variant a retry must rebuild after its adapter entry was
    /// evicted, while the evaluator still retains the request and its logical
    /// payload. That is the accepted variant when one was decided. A rejection
    /// is final only when its variant has nothing left to drop: no network
    /// body and no console record, the end of the degradation ladder. An
    /// earlier rejection is an unfinished preparation, and the retry resumes
    /// the ladder instead of keeping it.
    pub(crate) async fn retained_variant(
        &self,
        id: Uuid,
        ch_project: &str,
        request: &RequestId,
        payload: Fingerprint,
    ) -> Option<(Vec<Charge>, Decision)> {
        let project = self.project(id, ch_project).await;
        let mut state = project.state.lock().await;
        let now = self.clock.now();
        state
            .requests
            .retain(|_, known| now.signed_duration_since(known.seen_at) < RETENTION);
        let known = state.requests.get(request)?;
        if known.payload != payload {
            return None;
        }
        if let Some(accepted) = known
            .decisions
            .iter()
            .rev()
            .find(|(_, decision)| *decision == Decision::Accepted)
        {
            return Some(accepted.clone());
        }
        let (charges, decision) = known.decisions.last()?;
        (*decision == Decision::Rejected && final_rejection(charges))
            .then(|| (charges.clone(), *decision))
    }

    /// Today's limits and the day's projected usage: durable totals plus every
    /// retained residual. The caller orders degradation from this (§8.1).
    pub async fn projected(&self, id: Uuid, ch_project: &str) -> Result<(Quota, Usage)> {
        let project = self.project(id, ch_project).await;
        let mut state = project.state.lock().await;
        let now = self.clock.now();
        if !state.is_fresh(now) || !state.baseline.contains_key(&now.date_naive()) {
            drop(state);
            self.refresh(id, ch_project).await?;
            state = project.state.lock().await;
        }
        let day = self.clock.now().date_naive();
        let mut total = state.baseline.get(&day).copied().unwrap_or_default();
        if let Some(residual) = state.reserved.get(&day) {
            total = total.add(*residual)?;
        }
        Ok((
            state.quota,
            Usage {
                events: total.events,
                network_body_bytes: total.network_bytes,
                console_records: total.console,
                replay_bytes_stored: total.replay_bytes,
                ..Usage::default()
            },
        ))
    }
}

struct Frozen {
    key: (Contribution, NaiveDate),
    day: NaiveDate,
    generation: u64,
}

impl State {
    /// Keeps [`State::reservation_days`] exact whenever a reservation is
    /// dropped. Removing an identity's last day removes the identity.
    fn forget_reservation(&mut self, key: &(Contribution, NaiveDate)) {
        let empty = match self.reservation_days.get_mut(&key.0) {
            Some(days) => {
                days.retain(|day| *day != key.1);
                days.is_empty()
            }
            None => false,
        };
        if empty {
            self.reservation_days.remove(&key.0);
        }
    }

    fn is_fresh(&self, now: DateTime<Utc>) -> bool {
        self.loaded
            .is_some_and(|loaded| now >= loaded && now.signed_duration_since(loaded) < CACHE_TTL)
    }

    /// Bounds memory on a long-lived process. A request decision is kept for
    /// [`RETENTION`], twice the SDK's outbox lifetime. A batch contribution
    /// identity is kept for the day it charges plus two, past the 25 h ts
    /// horizon in which any batch carrying that record can still be admitted.
    /// Replay `first_ts` is clamped to that same horizon, but a retained replay
    /// reservation still outlives it, so replay identities are never dropped.
    fn prune(&mut self, now: DateTime<Utc>, loaded: &HashSet<NaiveDate>) {
        let expired = |seen_at: DateTime<Utc>| now.signed_duration_since(seen_at) >= RETENTION;
        self.requests.retain(|_, request| !expired(request.seen_at));
        if let Some(cutoff) = now.date_naive().checked_sub_days(Days::new(2)) {
            let removed = self
                .reservations
                .extract_if(|identity, reservation| {
                    !(matches!(identity.0, Contribution::Replay(_))
                        || reservation.charge.day >= cutoff)
                })
                .collect::<Vec<_>>();
            for (key, reservation) in removed {
                self.forget_reservation(&key);
                self.retotal(
                    reservation.charge.day,
                    reservation.residual,
                    Counters::default(),
                );
            }
        }
        // A day stays cached while a retained request or reservation still
        // refers to it, so an old replay day is read once, not per admission.
        let mut referenced = loaded.clone();
        referenced.extend(
            self.requests
                .values()
                .flat_map(|request| request.charges.iter().map(|charge| charge.day)),
        );
        referenced.extend(
            self.reservations
                .values()
                .map(|reservation| reservation.charge.day),
        );
        if let Some(cutoff) = now.date_naive().checked_sub_days(Days::new(2)) {
            self.baseline
                .retain(|day, _| *day >= cutoff || referenced.contains(day));
        }
    }

    fn retotal(&mut self, day: NaiveDate, previous: Counters, next: Counters) {
        if previous == next {
            return;
        }
        let total = self.reserved.entry(day).or_default();
        let subtract = |total: &mut u64, previous: u64, next: u64| {
            *total = total.saturating_sub(previous).saturating_add(next);
        };
        subtract(&mut total.events, previous.events, next.events);
        subtract(
            &mut total.replay_bytes,
            previous.replay_bytes,
            next.replay_bytes,
        );
        subtract(
            &mut total.network_bytes,
            previous.network_bytes,
            next.network_bytes,
        );
        subtract(&mut total.console, previous.console, next.console);
        if *total == Counters::default() {
            self.reserved.remove(&day);
        }
    }
}

/// A rejection ends the ladder only when the variant has nothing left to
/// drop. A network body can still be removed, and a console record can still
/// be removed; either means a later variant was never decided.
fn final_rejection(charges: &[Charge]) -> bool {
    charges
        .iter()
        .all(|charge| charge.amount.network_bytes == 0 && charge.amount.console == 0)
}

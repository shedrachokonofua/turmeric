//! Bounded data-plane snapshots. Cache hits never read Postgres.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use futures_util::FutureExt as _;
use tokio::sync::Semaphore;
use turmeric_protocol::valid_project_id;
use uuid::Uuid;

use crate::{Control, Error, Result};

pub struct ProjectVerification {
    /// Database project id. Quota admission keys reservations by this id,
    /// never by the token's ClickHouse project string.
    pub id: Uuid,
    pub timezone: String,
    pub origins: Vec<String>,
    pub keys: BTreeMap<String, Vec<u8>>,
}

/// Positive entries are evicted only by other positive entries.
const POSITIVE_CAPACITY: usize = 1024;
/// Negative entries never evict a positive entry, so an unauthenticated stream
/// of junk project strings cannot flush real projects out of the cache.
const NEGATIVE_CAPACITY: usize = 4096;
/// One permit per concurrent database miss, matching the control pool size.
const MAX_CONCURRENT_MISSES: usize = 8;
/// A miss that cannot start within this window fails fast instead of queueing
/// behind a stalled database. Cache hits never take a permit.
const PERMIT_TIMEOUT: Duration = Duration::from_millis(500);

type Lookup = Result<Option<Arc<ProjectVerification>>>;
/// One shared lookup per project: the handle of a task spawned on the runtime.
/// Dropping a caller — a client disconnect — neither aborts the query nor
/// unregisters the flight while another caller still needs it. A task that
/// panics yields `Error::Unavailable`, which every waiter can clone.
type Flight = futures_util::future::Shared<
    futures_util::future::Map<
        tokio::task::JoinHandle<Lookup>,
        fn(std::result::Result<Lookup, tokio::task::JoinError>) -> Lookup,
    >,
>;

fn joined(result: std::result::Result<Lookup, tokio::task::JoinError>) -> Lookup {
    result.unwrap_or_else(|_| Err(Error::Unavailable))
}

/// A capacity-bounded map with a fixed TTL. Each live entry has one record in
/// an expiry index, so replacement and removal cannot leave a slot that
/// evicts a newer value or stops cleanup. Index size is the live entry count,
/// at most `capacity`. Hit reads are a single map lookup. Insertion and
/// removal touch the index in O(log n); no lock holder scans the map.
struct BoundedMap<V> {
    entries: HashMap<String, (Instant, u64, V)>,
    /// `(expiry, generation)` uniquely names the live value of one key.
    by_expiry: BTreeMap<(Instant, u64), String>,
    next_generation: u64,
    capacity: usize,
}

impl<V> BoundedMap<V> {
    fn new(capacity: usize) -> Self {
        Self {
            entries: HashMap::new(),
            by_expiry: BTreeMap::new(),
            next_generation: 0,
            capacity,
        }
    }

    fn get_at(&self, key: &str, now: Instant) -> Option<&V> {
        match self.entries.get(key) {
            Some((expires, _, value)) if *expires > now => Some(value),
            _ => None,
        }
    }

    fn unindex(&mut self, key: &str) -> Option<(Instant, u64, V)> {
        let removed = self.entries.remove(key)?;
        self.by_expiry
            .remove(&(removed.0, removed.1))
            .expect("every live entry has one expiry index record");
        Some(removed)
    }

    /// Drops entries whose expiry is at or before `now`. Stops at the first
    /// later expiry, which is the earliest one still live.
    fn purge_expired(&mut self, now: Instant) {
        while let Some((&(expires, generation), key)) = self.by_expiry.iter().next() {
            if expires > now {
                break;
            }
            let key = key.clone();
            self.by_expiry.remove(&(expires, generation));
            self.entries.remove(&key);
        }
    }

    /// Inserts `value` expiring at `now + ttl`. A key already present keeps
    /// its slot: the old index record is replaced and nothing else is
    /// evicted. A new key first drops expired entries, then the
    /// earliest-expiring live entry when still at capacity.
    fn insert_at(&mut self, key: String, value: V, ttl: Duration, now: Instant) {
        let expires = now + ttl;
        if self.unindex(&key).is_none() {
            self.purge_expired(now);
            while self.entries.len() >= self.capacity {
                let Some((&(expires, generation), key)) = self.by_expiry.iter().next() else {
                    break;
                };
                let key = key.clone();
                self.by_expiry.remove(&(expires, generation));
                self.entries.remove(&key);
            }
        }
        let generation = self.next_generation;
        self.next_generation = self.next_generation.wrapping_add(1);
        self.by_expiry.insert((expires, generation), key.clone());
        self.entries.insert(key, (expires, generation, value));
    }

    fn insert(&mut self, key: String, value: V, ttl: Duration) {
        self.insert_at(key, value, ttl, Instant::now());
    }

    /// Drops the entry and its index record. A key that is not present is a
    /// no-op, so moving a key to the other map cannot leave a stale slot.
    fn remove(&mut self, key: &str) {
        self.unindex(key);
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries.len()
    }

    /// Live entries and index records are the same count, so metadata cannot
    /// grow with refreshes or polarity changes.
    #[cfg(test)]
    fn index_len(&self) -> usize {
        self.by_expiry.len()
    }
}

/// The outcome of asking for a miss permit: the permit holder either found the
/// answer already cached or joined the flight another caller registered.
enum Started {
    Cached(Option<Arc<ProjectVerification>>),
    Flight(Flight),
}

impl Default for CacheState {
    fn default() -> Self {
        Self {
            positive: BoundedMap::new(POSITIVE_CAPACITY),
            negative: BoundedMap::new(NEGATIVE_CAPACITY),
            inflight: HashMap::new(),
        }
    }
}

struct CacheState {
    positive: BoundedMap<Arc<ProjectVerification>>,
    negative: BoundedMap<()>,
    /// One flight per project currently being looked up. A task is inserted
    /// only after it holds a miss permit and removes itself when it finishes,
    /// so this map never holds more than `MAX_CONCURRENT_MISSES` entries.
    inflight: HashMap<String, Flight>,
}

impl CacheState {
    fn get_at(&self, project: &str, now: Instant) -> Option<Option<Arc<ProjectVerification>>> {
        if let Some(project) = self.positive.get_at(project, now) {
            return Some(Some(project.clone()));
        }
        self.negative.get_at(project, now).map(|()| None)
    }

    fn get(&self, project: &str) -> Option<Option<Arc<ProjectVerification>>> {
        self.get_at(project, Instant::now())
    }

    fn insert_positive(&mut self, project: String, value: Arc<ProjectVerification>, ttl: Duration) {
        self.negative.remove(&project);
        self.positive.insert(project, value, ttl);
    }

    fn insert_negative(&mut self, project: String, ttl: Duration) {
        self.positive.remove(&project);
        self.negative.insert(project, (), ttl);
    }

    /// Same as the insert pair, but expiry is measured from `now` so tests
    /// can order entries without sleeping.
    #[cfg(test)]
    fn insert_positive_at(
        &mut self,
        project: String,
        value: Arc<ProjectVerification>,
        ttl: Duration,
        now: Instant,
    ) {
        self.negative.remove(&project);
        self.positive.insert_at(project, value, ttl, now);
    }

    #[cfg(test)]
    fn insert_negative_at(&mut self, project: String, ttl: Duration, now: Instant) {
        self.positive.remove(&project);
        self.negative.insert_at(project, (), ttl, now);
    }
}

/// Unknown projects share the TTL of positive entries but live in their own
/// bounded map. Expired entries are never served, including when the database
/// is unavailable. The map lock is held only across reads and writes, never
/// across a database round trip, and one lookup per project serves every
/// concurrent caller even when the caller that started it disconnects.
pub struct ProjectCache {
    control: Control,
    ttl: Duration,
    permit_timeout: Duration,
    misses: Arc<Semaphore>,
    state: Arc<Mutex<CacheState>>,
}

impl Clone for ProjectCache {
    fn clone(&self) -> Self {
        Self {
            control: self.control.clone(),
            ttl: self.ttl,
            permit_timeout: self.permit_timeout,
            misses: Arc::clone(&self.misses),
            state: Arc::clone(&self.state),
        }
    }
}

impl ProjectCache {
    pub fn new(control: Control) -> Self {
        Self::with_ttl(control, Duration::from_secs(60))
    }

    pub fn with_ttl(control: Control, ttl: Duration) -> Self {
        Self {
            control,
            ttl,
            permit_timeout: PERMIT_TIMEOUT,
            misses: Arc::new(Semaphore::new(MAX_CONCURRENT_MISSES)),
            state: Arc::new(Mutex::new(CacheState::default())),
        }
    }

    /// The control connection this cache was built with. Ingest uses it as
    /// the process-scoped quota source without opening a second pool.
    pub fn control(&self) -> Control {
        self.control.clone()
    }

    pub async fn resolve(&self, project: &str) -> Result<Option<Arc<ProjectVerification>>> {
        // A project id the control plane would reject can never be a row, so
        // it is neither a cache entry nor a database miss.
        if !valid_project_id(project) {
            return Ok(None);
        }
        // A hit is a synchronous map read: no database, no permit, no await.
        if let Some(hit) = self.state().get(project) {
            return Ok(hit);
        }
        self.miss(project).await
    }

    async fn miss(&self, project: &str) -> Lookup {
        let flight = {
            let state = self.state();
            // A lookup may have finished between the read above and this lock.
            if let Some(hit) = state.get(project) {
                return Ok(hit);
            }
            state.inflight.get(project).cloned()
        };
        let flight = match flight {
            Some(flight) => flight,
            None => match self.start(project).await? {
                Started::Cached(hit) => return Ok(hit),
                Started::Flight(flight) => flight,
            },
        };
        // The flight is a `Shared` handle: dropping it leaves the spawned task
        // running and registered for the next caller.
        flight.await
    }

    /// Takes a miss permit and registers the flight that will hold it. A
    /// caller that lost the race to another caller's registration joins that
    /// flight instead, so one project never occupies two permits.
    async fn start(&self, project: &str) -> Result<Started> {
        let permit = tokio::time::timeout(
            self.permit_timeout,
            Arc::clone(&self.misses).acquire_owned(),
        )
        .await
        .map_err(|_| Error::Unavailable)?
        .map_err(|_| Error::Unavailable)?;
        let mut state = self.state();
        // Re-checked under the same lock the insert uses, so two callers that
        // both missed cannot both start a lookup.
        if let Some(hit) = state.get(project) {
            return Ok(Started::Cached(hit));
        }
        if let Some(flight) = state.inflight.get(project) {
            return Ok(Started::Flight(flight.clone()));
        }
        let key = project.to_owned();
        let lookup_key = key.clone();
        let cache = self.clone();
        // The task may start on another worker before this caller registers
        // its flight, so it waits for that registration before touching the
        // database. Without the gate a fast lookup could finish, clean up and
        // leave a completed entry behind forever.
        let (registered, wait) = tokio::sync::oneshot::channel();
        let flight = tokio::spawn(async move {
            let _permit = permit;
            if wait.await.is_err() {
                return Err(Error::Unavailable);
            }
            // Removes the entry when the lookup finishes or panics, so the key
            // is never wedged and the permit is never leaked.
            let _cleanup = InflightGuard {
                cache: &cache,
                project: &lookup_key,
            };
            cache.load(&lookup_key).await
        })
        .map(joined as fn(std::result::Result<Lookup, tokio::task::JoinError>) -> Lookup)
        .shared();
        state.inflight.insert(key, flight.clone());
        drop(state);
        let _ = registered.send(());
        Ok(Started::Flight(flight))
    }

    async fn load(&self, project: &str) -> Lookup {
        // No map lock is held across these round trips.
        let Some(id) = self.control.ingest_project_id(project).await? else {
            self.state().insert_negative(project.to_owned(), self.ttl);
            return Ok(None);
        };
        let verification = Arc::new(ProjectVerification {
            id,
            timezone: self.control.settings(id).await?.timezone,
            origins: self.control.origins(id).await?,
            keys: self
                .control
                .signing_keys(id)
                .await?
                .into_iter()
                .map(|key| (key.kid, key.key_bytes))
                .collect(),
        });
        self.state()
            .insert_positive(project.to_owned(), verification.clone(), self.ttl);
        Ok(Some(verification))
    }

    fn state(&self) -> MutexGuard<'_, CacheState> {
        // A panic elsewhere must not wedge project resolution.
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }
}

/// Removes a flight once its lookup finishes or panics. The lookup runs in its
/// own task, so no caller cancelling — including the one that started it — can
/// unregister a flight another caller is still waiting on.
struct InflightGuard<'a> {
    cache: &'a ProjectCache,
    project: &'a str,
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        self.cache.state().inflight.remove(self.project);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn verification(id: Uuid) -> Arc<ProjectVerification> {
        Arc::new(ProjectVerification {
            id,
            timezone: "UTC".into(),
            origins: Vec::new(),
            keys: BTreeMap::new(),
        })
    }

    #[test]
    fn negative_entries_never_evict_a_positive_entry() {
        let mut state = CacheState::default();
        let ttl = Duration::from_secs(60);
        let id = Uuid::new_v4();
        state.insert_positive("known".into(), verification(id), ttl);
        for index in 0..5_000 {
            // Unique keys, so every one is a miss of its own.
            state.insert_negative(format!("unknown-{index}"), ttl);
        }
        let hit = state.get("known").expect("positive entry is still cached");
        assert_eq!(hit.expect("positive").id, id);
        assert_eq!(state.positive.len(), 1);
        assert_eq!(state.negative.len(), NEGATIVE_CAPACITY);
    }

    #[test]
    fn a_project_id_outside_the_column_constraint_is_not_a_lookup() {
        assert!(!valid_project_id(""));
        assert!(!valid_project_id(&"a".repeat(65)));
        assert!(!valid_project_id("Has-Upper"));
        assert!(!valid_project_id("ch project"));
        assert!(!valid_project_id("ch/project"));
        assert!(valid_project_id("ch-0123456789abcdef"));
        assert!(valid_project_id("a"));
        assert!(valid_project_id(&"a".repeat(64)));
    }

    #[test]
    fn an_expired_entry_is_never_served_and_insert_evicts_it() {
        let mut map: BoundedMap<u8> = BoundedMap::new(2);
        let now = Instant::now();
        map.insert_at("a".into(), 1, Duration::ZERO, now);
        assert!(map.get_at("a", now).is_none());
        map.insert_at("b".into(), 2, Duration::from_secs(60), now);
        map.insert_at("c".into(), 3, Duration::from_secs(60), now);
        assert!(map.get_at("a", now).is_none());
        assert_eq!(map.get_at("b", now).copied(), Some(2));
        assert_eq!(map.get_at("c", now).copied(), Some(3));
        assert_eq!(map.len(), 2);
        assert_eq!(map.index_len(), map.len());
    }

    /// The expiry index holds one record per live entry. After refreshes and
    /// polarity changes it is still exactly the live count, never more than
    /// the map's capacity.
    fn assert_index_bounded(state: &CacheState) {
        assert_eq!(state.positive.index_len(), state.positive.len());
        assert_eq!(state.negative.index_len(), state.negative.len());
        assert!(state.positive.index_len() <= POSITIVE_CAPACITY);
        assert!(state.negative.index_len() <= NEGATIVE_CAPACITY);
    }

    #[test]
    fn refreshing_at_capacity_keeps_the_unrelated_entry_and_is_evicted_last() {
        let mut state = CacheState::default();
        let ttl = Duration::from_secs(60);
        let start = Instant::now();
        let refreshed_id = Uuid::new_v4();
        let second_id = Uuid::new_v4();
        // `refreshed` is the oldest slot. The old queue left a refresh there,
        // so the next newcomer evicted it and kept `second`.
        state.insert_positive_at("refreshed".into(), verification(refreshed_id), ttl, start);
        state.insert_positive_at("second".into(), verification(second_id), ttl, start);
        for index in 0..POSITIVE_CAPACITY - 2 {
            state.insert_positive_at(
                format!("other-{index}"),
                verification(Uuid::new_v4()),
                ttl,
                start,
            );
        }
        assert_eq!(state.positive.len(), POSITIVE_CAPACITY);

        // Refreshing a resident key must not evict anyone. Its new expiry is
        // later than every entry that still carries `start`.
        let later = start + Duration::from_secs(30);
        state.insert_positive_at("refreshed".into(), verification(refreshed_id), ttl, later);
        assert_eq!(state.positive.len(), POSITIVE_CAPACITY);
        assert_eq!(
            state
                .get_at("second", later)
                .expect("second stays through the refresh")
                .expect("positive")
                .id,
            second_id
        );
        assert_eq!(
            state
                .get_at("refreshed", later)
                .expect("refreshed stays")
                .expect("positive")
                .id,
            refreshed_id
        );
        assert_index_bounded(&state);

        // One new key evicts `second`, the earliest expiry left. A refresh
        // that kept its old slot would be evicted instead, and `second`
        // would survive.
        state.insert_positive_at("newcomer".into(), verification(Uuid::new_v4()), ttl, later);
        assert!(
            state.get_at("second", later).is_none(),
            "the unrefreshed expiry leaves"
        );
        assert!(
            state.get_at("refreshed", later).is_some(),
            "the refreshed entry is newer than second"
        );
        assert!(state.get_at("newcomer", later).is_some());
        assert_eq!(state.positive.len(), POSITIVE_CAPACITY);
        assert_index_bounded(&state);
    }

    #[test]
    fn refreshing_the_oldest_entry_does_not_block_expiry_of_the_rest() {
        let mut state = CacheState::default();
        let ttl = Duration::from_secs(60);
        let start = Instant::now();
        let refreshed = Uuid::new_v4();
        let second = Uuid::new_v4();
        state.insert_positive_at("oldest".into(), verification(refreshed), ttl, start);
        state.insert_positive_at("second".into(), verification(second), ttl, start);
        // The oldest slot is refreshed, so it now expires after `second`.
        let refreshed_at = start + Duration::from_secs(30);
        state.insert_positive_at("oldest".into(), verification(refreshed), ttl, refreshed_at);

        // Past `second`'s original expiry, still inside the refresh's TTL.
        let after_second = start + ttl + Duration::from_secs(1);
        assert!(
            after_second < refreshed_at + ttl,
            "the refreshed entry is still inside its TTL"
        );
        assert!(state.get_at("second", after_second).is_none());
        assert_eq!(
            state
                .get_at("oldest", after_second)
                .expect("refreshed entry is served")
                .expect("positive")
                .id,
            refreshed
        );

        // The next insert purges `second` even though `oldest` used to sit in
        // front of it, and does not evict the still-fresh refresh.
        state.insert_positive_at(
            "newcomer".into(),
            verification(Uuid::new_v4()),
            ttl,
            after_second,
        );
        assert!(state.get_at("second", after_second).is_none());
        assert!(state.get_at("oldest", after_second).is_some());
        assert!(state.get_at("newcomer", after_second).is_some());
        assert_eq!(state.positive.len(), 2);
        assert_index_bounded(&state);
    }

    #[test]
    fn polarity_changes_do_not_evict_the_current_value_or_grow_the_index() {
        let mut state = CacheState::default();
        let ttl = Duration::from_secs(60);
        let start = Instant::now();
        let id = Uuid::new_v4();
        // The whole alternation stays inside one TTL, so a neighbour that
        // disappears was evicted by a stale slot, not by expiry.
        let mut now = start;
        for round in 0..20 {
            now += Duration::from_millis(1);
            state.insert_positive_at("mover".into(), verification(id), ttl, now);
            now += Duration::from_millis(1);
            state.insert_negative_at("mover".into(), ttl, now);
            now += Duration::from_millis(1);
            state.insert_positive_at("mover".into(), verification(id), ttl, now);
            assert!(
                state.get_at("mover", now).expect("current value").is_some(),
                "round {round} lost the current positive value"
            );
            assert_index_bounded(&state);
        }
        assert_eq!(state.positive.len(), 1, "only mover is live so far");
        assert_eq!(state.negative.len(), 0, "the last transition was positive");

        // Fill both maps up to the resident key. A stale slot left by the
        // alternation would evict `mover` before the maps are full.
        for index in 0..POSITIVE_CAPACITY - 1 {
            state.insert_positive_at(
                format!("positive-{index}"),
                verification(Uuid::new_v4()),
                ttl,
                now,
            );
        }
        for index in 0..NEGATIVE_CAPACITY {
            state.insert_negative_at(format!("negative-{index}"), ttl, now);
        }
        assert_eq!(
            state
                .get_at("mover", now)
                .expect("mover survives a full positive map")
                .expect("positive")
                .id,
            id
        );
        assert_eq!(state.negative.get_at("mover", now), None);
        assert_eq!(state.positive.len(), POSITIVE_CAPACITY);
        assert_eq!(state.negative.len(), NEGATIVE_CAPACITY);
        assert_index_bounded(&state);

        // One more positive insert evicts the earliest expiry. Every entry
        // shares `now`, so that is the oldest generation: `mover`, not a
        // neighbour inserted after it.
        state.insert_positive_at("one-more".into(), verification(Uuid::new_v4()), ttl, now);
        assert!(state.get_at("mover", now).is_none());
        assert!(state.get_at("positive-0", now).is_some());
        assert!(state.get_at("one-more", now).is_some());
        assert_eq!(state.positive.len(), POSITIVE_CAPACITY);
        assert_index_bounded(&state);
    }
}

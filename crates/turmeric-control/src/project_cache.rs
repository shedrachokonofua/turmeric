//! Bounded data-plane snapshots. Cache hits never read Postgres.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use futures_util::FutureExt as _;
use tokio::sync::Semaphore;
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

/// A capacity-bounded map with a fixed TTL. Insertion order and expiry order
/// are the same sequence, so a queue of keys evicts and expires the oldest
/// entry in O(1); no lock holder ever scans the map.
struct BoundedMap<V> {
    entries: HashMap<String, (Instant, V)>,
    order: VecDeque<String>,
    capacity: usize,
}

impl<V> BoundedMap<V> {
    fn new(capacity: usize) -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
            capacity,
        }
    }

    fn get(&self, key: &str) -> Option<&V> {
        match self.entries.get(key) {
            Some((expires, value)) if *expires > Instant::now() => Some(value),
            _ => None,
        }
    }

    /// Inserts `value` with `ttl`, dropping the oldest entry when full. Every
    /// queue slot is pushed and popped once, so the work here is amortized
    /// O(1) and a lock holder never scans the map.
    fn insert(&mut self, key: String, value: V, ttl: Duration) {
        let now = Instant::now();
        if self.entries.remove(&key).is_none() {
            while let Some(oldest) = self.order.front() {
                match self.entries.get(oldest) {
                    Some((expires, _)) if *expires <= now => {
                        let oldest = self.order.pop_front().expect("front exists");
                        self.entries.remove(&oldest);
                    }
                    // A key that moved to the other map leaves its slot here.
                    None => {
                        self.order.pop_front();
                    }
                    _ => break,
                }
            }
            while self.entries.len() >= self.capacity {
                let Some(oldest) = self.order.pop_front() else {
                    break;
                };
                self.entries.remove(&oldest);
            }
            self.order.push_back(key.clone());
        }
        self.entries.insert(key, (now + ttl, value));
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries.len()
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
    fn get(&self, project: &str) -> Option<Option<Arc<ProjectVerification>>> {
        if let Some(project) = self.positive.get(project) {
            return Some(Some(project.clone()));
        }
        self.negative.get(project).map(|()| None)
    }

    fn insert_positive(&mut self, project: String, value: Arc<ProjectVerification>, ttl: Duration) {
        self.negative.entries.remove(&project);
        self.positive.insert(project, value, ttl);
    }

    fn insert_negative(&mut self, project: String, ttl: Duration) {
        self.positive.entries.remove(&project);
        self.negative.insert(project, (), ttl);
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

/// `ch_project_id` is `^[a-z0-9_-]{1,64}$` (the `projects` check constraint).
/// Anything else cannot be a row, so it must not allocate a cache entry or
/// open a database round trip.
fn valid_project_id(value: &str) -> bool {
    (1..=64).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"_-".contains(&byte))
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
        map.insert("a".into(), 1, Duration::ZERO);
        assert!(map.get("a").is_none());
        map.insert("b".into(), 2, Duration::from_secs(60));
        map.insert("c".into(), 3, Duration::from_secs(60));
        assert!(map.get("a").is_none());
        assert!(map.get("b").is_some());
        assert!(map.get("c").is_some());
        assert_eq!(map.len(), 2);
    }
}

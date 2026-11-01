//! Bounded data-plane snapshots. Cache hits never read Postgres.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tokio::sync::{OnceCell, Semaphore};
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

struct PositiveEntry {
    expires: Instant,
    project: Arc<ProjectVerification>,
}

type Lookup = Result<Option<Arc<ProjectVerification>>>;
type LookupCell = OnceCell<Lookup>;

#[derive(Default)]
struct CacheState {
    positive: HashMap<String, PositiveEntry>,
    negative: HashMap<String, Instant>,
    /// One cell per project currently being looked up; concurrent callers
    /// share its result instead of issuing their own query.
    inflight: HashMap<String, Arc<LookupCell>>,
}

impl CacheState {
    fn get(&self, project: &str) -> Option<Option<Arc<ProjectVerification>>> {
        let now = Instant::now();
        if let Some(entry) = self.positive.get(project)
            && entry.expires > now
        {
            return Some(Some(entry.project.clone()));
        }
        if let Some(expires) = self.negative.get(project)
            && *expires > now
        {
            return Some(None);
        }
        None
    }

    fn purge_expired(&mut self, now: Instant) {
        self.positive.retain(|_, entry| entry.expires > now);
        self.negative.retain(|_, expires| *expires > now);
    }

    fn insert_positive(&mut self, project: String, value: Arc<ProjectVerification>, ttl: Duration) {
        let now = Instant::now();
        self.purge_expired(now);
        self.negative.remove(&project);
        if self.positive.len() >= POSITIVE_CAPACITY
            && let Some(oldest) = self
                .positive
                .iter()
                .min_by_key(|(_, entry)| entry.expires)
                .map(|(key, _)| key.clone())
        {
            self.positive.remove(&oldest);
        }
        self.positive.insert(
            project,
            PositiveEntry {
                expires: now + ttl,
                project: value,
            },
        );
    }

    fn insert_negative(&mut self, project: String, ttl: Duration) {
        let now = Instant::now();
        self.purge_expired(now);
        self.positive.remove(&project);
        if self.negative.len() >= NEGATIVE_CAPACITY
            && let Some(oldest) = self
                .negative
                .iter()
                .min_by_key(|(_, expires)| *expires)
                .map(|(key, _)| key.clone())
        {
            self.negative.remove(&oldest);
        }
        self.negative.insert(project, now + ttl);
    }
}

/// Unknown projects share the TTL of positive entries but live in their own
/// bounded map. Expired entries are never served, including when the database
/// is unavailable. The map lock is held only across reads and writes, never
/// across a database round trip, and one lookup per project serves every
/// concurrent caller.
pub struct ProjectCache {
    control: Control,
    ttl: Duration,
    permit_timeout: Duration,
    misses: Semaphore,
    state: Mutex<CacheState>,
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
            misses: Semaphore::new(MAX_CONCURRENT_MISSES),
            state: Mutex::new(CacheState::default()),
        }
    }

    /// The control connection this cache was built with. Ingest uses it as
    /// the process-scoped quota source without opening a second pool.
    pub fn control(&self) -> Control {
        self.control.clone()
    }

    pub async fn resolve(&self, project: &str) -> Result<Option<Arc<ProjectVerification>>> {
        // A hit is a synchronous map read: no database, no permit, no await.
        if let Some(hit) = self.state().get(project) {
            return Ok(hit);
        }
        let cell = {
            let mut state = self.state();
            // A lookup may have finished between the read above and this lock.
            if let Some(hit) = state.get(project) {
                return Ok(hit);
            }
            state
                .inflight
                .entry(project.to_owned())
                .or_insert_with(|| Arc::new(LookupCell::new()))
                .clone()
        };
        // Concurrent misses for this project share one lookup; `get_or_init`
        // re-runs it for the waiters if the initiating task is cancelled.
        let result = cell.get_or_init(|| self.lookup(project, &cell)).await;
        Ok(result.clone())
    }

    async fn lookup(&self, project: &str, cell: &Arc<LookupCell>) -> Lookup {
        let _cleanup = InflightCleanup {
            cache: self,
            project,
            cell,
        };
        let _permit = tokio::time::timeout(self.permit_timeout, self.misses.acquire())
            .await
            .map_err(|_| Error::Unavailable)?
            .map_err(|_| Error::Unavailable)?;
        self.load(project).await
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

/// Removes the in-flight entry when its lookup finishes, fails or is dropped,
/// so a cancelled lookup never wedges the project or leaks the map.
struct InflightCleanup<'a> {
    cache: &'a ProjectCache,
    project: &'a str,
    cell: &'a Arc<LookupCell>,
}

impl Drop for InflightCleanup<'_> {
    fn drop(&mut self) {
        let mut state = self.cache.state();
        if state
            .inflight
            .get(self.project)
            .is_some_and(|cell| Arc::ptr_eq(cell, self.cell))
        {
            state.inflight.remove(self.project);
        }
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
}

//! In-process query result cache (spec §11, §23).
//!
//! One process holds at most [`CAPACITY_BYTES`] of result JSON. Entries are
//! evicted least-recently-used, and a whole project's entries are dropped
//! when its data mark moves, so a late event, a mapping write, a definition
//! change or a settings change cannot be served from a stale result. A hit
//! returns the stored JSON and does not compile or execute. A result larger
//! than the job cap is not admitted. The key is [`turmeric_query::cache_key`],
//! which carries the committed data marks, so a late event or a mapping
//! write moves it. Cross-process reuse through the ClickHouse query cache is
//! required by §11 but not available on the shipped reader; docs/spec.md
//! records the observed failure.

use std::collections::HashMap;
use std::sync::Mutex;

use chrono::{DateTime, Utc};
use serde_json::Value;
use turmeric_control::{DataMarks, MAX_RESULT_BYTES};
use turmeric_query::{Authority, CacheKey, DefinitionVersions, Insight, cache_key};
use uuid::Uuid;

/// Retained result bytes. A result is already capped at 1 MiB, and the
/// process keeps one: a second admission evicts the least recently used.
/// That sits inside the API role's ~100 MiB idle RSS (§23). The map stores
/// the JSON already returned to a client, not a second copy of the scan.
pub const CAPACITY_BYTES: usize = MAX_RESULT_BYTES;
/// How long an entry is served. Event TTL and identity expiry have no write,
/// so this is the bound on a result those deletes would change. It is also
/// the longest a result compiled from a lagging definition mirror is served.
const ENTRY_TTL: std::time::Duration = std::time::Duration::from_secs(60);
/// Evictions one admission performs. Each scans the map, so an admission
/// does not scan it once per victim.
const EVICT_PER_ADMISSION: usize = 8;

/// What a lookup found, or why it did not.
#[derive(Debug, Clone, PartialEq)]
pub enum Lookup {
    /// The stored result. Returning it contacts neither Postgres nor ClickHouse.
    Hit(Value),
    /// Nothing stored, or the project's mark has moved since it was stored.
    Miss,
}

struct Entry {
    project: Uuid,
    /// Compact JSON bytes. The admission decision and the capacity both use it.
    bytes: usize,
    result: Value,
    marks: DataMarks,
    /// Monotonic use counter. Lower was used less recently.
    used: u64,
    /// When the entry stops being served. Event and identity expiry have no
    /// write of their own, so this is what drops a result they no longer match.
    expires: std::time::Instant,
}

/// Process-local bounded cache. Cloning shares the map.
#[derive(Clone)]
pub struct Cache {
    inner: std::sync::Arc<Mutex<State>>,
}

struct State {
    entries: HashMap<String, Entry>,
    /// Digest of each project, so a mark change drops that project only.
    by_project: HashMap<Uuid, Vec<String>>,
    retained: usize,
    clock: u64,
}

impl Cache {
    pub fn new() -> Self {
        Self {
            inner: std::sync::Arc::new(Mutex::new(State {
                entries: HashMap::new(),
                by_project: HashMap::new(),
                retained: 0,
                clock: 0,
            })),
        }
    }

    /// Bytes currently retained. A test reads this to prove eviction.
    pub fn retained_bytes(&self) -> usize {
        self.inner.lock().expect("cache lock").retained
    }

    /// Drops every entry of `project`. A data-mark notification calls this;
    /// the next lookup also misses when the stored mark differs, so a lost
    /// notification does not serve a stale result.
    pub fn invalidate(&self, project: Uuid) {
        let mut state = self.inner.lock().expect("cache lock");
        state.drop_project(project);
    }

    /// The stored result when `key` was admitted under `marks`.
    pub fn get(&self, key: &CacheKey, marks: DataMarks) -> Lookup {
        let mut state = self.inner.lock().expect("cache lock");
        let stale = match state.entries.get(&key.digest) {
            None => return Lookup::Miss,
            Some(entry) if entry.expires <= std::time::Instant::now() => Some(entry.project),
            Some(entry) if entry.marks != marks => Some(entry.project),
            Some(_) => None,
        };
        if let Some(project) = stale {
            state.drop_project(project);
            return Lookup::Miss;
        }
        state.clock += 1;
        let used = state.clock;
        let entry = state.entries.get_mut(&key.digest).expect("present");
        entry.used = used;
        Lookup::Hit(entry.result.clone())
    }

    /// Stores `result` when its compact JSON fits the job cap and the budget.
    /// A larger result is refused: the caller still returns it, uncached.
    /// Replacing an existing key frees its previous bytes first.
    pub fn insert(&self, key: &CacheKey, project: Uuid, marks: DataMarks, result: &Value) -> bool {
        let bytes = match compact_len(result) {
            Some(bytes) if bytes <= CAPACITY_BYTES => bytes,
            _ => return false,
        };
        let mut state = self.inner.lock().expect("cache lock");
        if let Some(previous) = state.entries.remove(&key.digest) {
            state.retained -= previous.bytes;
            if let Some(digests) = state.by_project.get_mut(&previous.project) {
                digests.retain(|digest| digest != &key.digest);
            }
        }
        let mut removed = 0;
        while state.retained + bytes > CAPACITY_BYTES {
            let Some(oldest) = state
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.used)
                .map(|(digest, _)| digest.clone())
            else {
                return false;
            };
            state.drop_digest(&oldest);
            removed += 1;
            // One admission does not scan the whole map repeatedly. What
            // remains over the cap is refused rather than evicted here.
            if removed == EVICT_PER_ADMISSION {
                return false;
            }
        }
        state.clock += 1;
        let used = state.clock;
        state.entries.insert(
            key.digest.clone(),
            Entry {
                project,
                bytes,
                result: result.clone(),
                marks,
                used,
                expires: std::time::Instant::now() + ENTRY_TTL,
            },
        );
        state
            .by_project
            .entry(project)
            .or_default()
            .push(key.digest.clone());
        state.retained += bytes;
        true
    }
}

impl Default for Cache {
    fn default() -> Self {
        Self::new()
    }
}

impl State {
    fn drop_project(&mut self, project: Uuid) {
        let Some(digests) = self.by_project.remove(&project) else {
            return;
        };
        for digest in digests {
            self.drop_digest(&digest);
        }
    }

    fn drop_digest(&mut self, digest: &str) {
        let Some(entry) = self.entries.remove(digest) else {
            return;
        };
        self.retained -= entry.bytes;
        if let Some(digests) = self.by_project.get_mut(&entry.project) {
            digests.retain(|candidate| candidate != digest);
            if digests.is_empty() {
                self.by_project.remove(&entry.project);
            }
        }
    }
}

/// Compact JSON length, or `None` when the value cannot be encoded.
fn compact_len(value: &Value) -> Option<usize> {
    let mut writer = CountingWriter { written: 0 };
    serde_json::to_writer(&mut writer, value).ok()?;
    Some(writer.written)
}

struct CountingWriter {
    written: usize,
}

impl std::io::Write for CountingWriter {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        self.written = self
            .written
            .checked_add(buffer.len())
            .ok_or_else(|| std::io::Error::other("result length overflow"))?;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The key an attempt uses. `project` is the control-plane id, `authority`
/// is the one the control plane resolved for the actor who asked, and
/// `marks` are the project's committed data generations.
pub fn key_for(
    insight: &Insight,
    project: Uuid,
    timezone: &str,
    definitions: &DefinitionVersions,
    authority: &Authority,
    marks: DataMarks,
    now: DateTime<Utc>,
) -> CacheKey {
    let marks = turmeric_query::DataMarks {
        events: marks.events,
        identity: marks.identity,
        definitions: marks.definitions,
        settings: marks.settings,
    };
    cache_key(
        insight,
        project,
        timezone,
        definitions,
        authority,
        marks,
        now,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use turmeric_query::{DefinitionVersions, cache_key, test_authority};

    fn key(name: &str) -> CacheKey {
        let insight = serde_json::from_value(json!({
            "version": 1,
            "date_range": {"type": "absolute", "since": "2026-03-28T00:00:00Z", "until": "2026-03-31T00:00:00Z"},
            "interval": "day",
            "insight": {"kind": "trends", "series": [{"source": "event", "name": name, "math": {"type": "total"}}], "display": "line"}
        }))
        .unwrap();
        cache_key(
            &insight,
            Uuid::nil(),
            "UTC",
            &DefinitionVersions::default(),
            &test_authority(),
            turmeric_query::DataMarks::default(),
            Utc::now(),
        )
    }

    fn marks(events: u64) -> DataMarks {
        DataMarks {
            events,
            ..DataMarks::default()
        }
    }

    #[test]
    fn a_hit_returns_the_stored_result_and_a_moved_mark_misses() {
        let cache = Cache::new();
        let key = key("view");
        let result = json!({"series": []});
        assert!(cache.insert(&key, Uuid::nil(), marks(1), &result));
        assert_eq!(cache.get(&key, marks(1)), Lookup::Hit(result));
        assert_eq!(cache.get(&key, marks(2)), Lookup::Miss);
        assert_eq!(cache.retained_bytes(), 0);
    }

    #[test]
    fn projects_do_not_share_and_eviction_drops_the_least_recent() {
        let cache = Cache::new();
        let project_a = Uuid::nil();
        let project_b = Uuid::from_u128(1);
        let kept = key("kept");
        let evicted = key("evicted");
        let filler = json!({"value": "a".repeat(MAX_RESULT_BYTES / 2)});
        let small = json!({"value": "kept"});
        let filler_bytes = compact_len(&filler).expect("encodes");
        let small_bytes = compact_len(&small).expect("encodes");
        assert!(filler_bytes + small_bytes <= CAPACITY_BYTES);
        assert!(2 * filler_bytes > CAPACITY_BYTES);
        assert!(cache.insert(&evicted, project_a, marks(0), &filler));
        assert!(cache.insert(&kept, project_a, marks(0), &small));
        // Touch `kept` so `evicted` is the least recent.
        assert!(matches!(cache.get(&kept, marks(0)), Lookup::Hit(_)));
        let third = key("third");
        assert!(cache.insert(&third, project_b, marks(0), &filler));
        assert!(matches!(cache.get(&kept, marks(0)), Lookup::Hit(_)));
        assert_eq!(cache.get(&evicted, marks(0)), Lookup::Miss);
        cache.invalidate(project_b);
        assert_eq!(cache.get(&third, marks(0)), Lookup::Miss);
        assert!(matches!(cache.get(&kept, marks(0)), Lookup::Hit(_)));
    }

    #[test]
    fn a_result_over_the_job_cap_is_not_admitted() {
        let cache = Cache::new();
        let huge = json!("a".repeat(MAX_RESULT_BYTES));
        assert!(!cache.insert(&key("huge"), Uuid::nil(), marks(0), &huge));
        assert_eq!(cache.retained_bytes(), 0);
    }
}

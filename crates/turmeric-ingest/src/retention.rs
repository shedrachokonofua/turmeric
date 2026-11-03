//! Process-wide budget for retained quota decisions.
//!
//! Admission answers a matching retry from metadata, never from the accepted
//! payload: a batch keeps its logical fingerprint, decision, ordered charges,
//! warning reasons and retained timestamps; a record identity keeps its
//! payload fingerprint and retained timestamp; a replay chunk keeps its logical
//! fingerprint, decision, ordered charges and first-admission timestamps. A
//! retry re-normalizes its own body against that metadata, so the original
//! channels, bodies, plaintext, parsed events and assets are not retained.
//!
//! One [`Retention`] belongs to the process and is shared by the batch and
//! replay quota adapters, so both account against one byte bound. Entries are
//! byte-accounted: inserting evicts the least recently used entries until the
//! configured bound holds. Each entry also expires at its own instant (request
//! decisions and replay entries after
//! [`RETENTION`](crate::quota::RETENTION), record identities at charge day +
//! 3), and expiry is swept from an ordered index, so neither the sweep nor an
//! admission scans every retained entry.
//!
//! Eviction is a new admission: dropping retained metadata never touches the
//! evaluator's request decisions or accounting reservations. A retry after an
//! eviction re-normalizes and is admitted again against the evaluator, which
//! still owns its own retention and reservations.

use std::{
    collections::{BTreeMap, HashMap},
    mem::size_of,
    sync::{Mutex, MutexGuard},
};

use chrono::{DateTime, Utc};

use turmeric_protocol::usage::Contribution;
use turmeric_protocol::warnings::WarningReason;
use turmeric_telemetry::Metrics;
use uuid::Uuid;

use crate::quota::{Charge, Decision, Fingerprint};

/// The identity of one retained entry. Project and ClickHouse project are
/// part of the key, so one process-wide budget serves every tenant.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Key {
    /// A batch request's retained projection.
    Batch {
        project: Uuid,
        ch_project: String,
        batch: String,
    },
    /// One contribution identity's retained payload and timestamp.
    Record {
        project: Uuid,
        ch_project: String,
        identity: Contribution,
    },
    /// One replay chunk's retained admission.
    Replay {
        project: Uuid,
        ch_project: String,
        chunk: Uuid,
    },
}

impl Key {
    pub fn batch(project: Uuid, ch_project: &str, batch: &str) -> Self {
        Self::Batch {
            project,
            ch_project: ch_project.to_owned(),
            batch: batch.to_owned(),
        }
    }

    pub fn record(project: Uuid, ch_project: &str, identity: Contribution) -> Self {
        Self::Record {
            project,
            ch_project: ch_project.to_owned(),
            identity,
        }
    }

    pub fn replay(project: Uuid, ch_project: &str, chunk: Uuid) -> Self {
        Self::Replay {
            project,
            ch_project: ch_project.to_owned(),
            chunk,
        }
    }
}

/// Everything a matching retry of an admitted batch needs to answer again.
/// The normalized channels and payload are deliberately absent.
#[derive(Debug, Clone)]
pub struct BatchRetained {
    pub fingerprint: Fingerprint,
    pub decision: Decision,
    pub charges: Vec<Charge>,
    pub reasons: Vec<WarningReason>,
    pub received_at: DateTime<Utc>,
}

/// The first logical payload and charge time of one contribution identity.
#[derive(Debug, Clone, Copy)]
pub struct RecordRetained {
    pub payload: Fingerprint,
    pub ts: DateTime<Utc>,
    pub expires: DateTime<Utc>,
}

/// Everything a matching retry of an admitted replay chunk needs to answer
/// again. The accepted chunk, its plaintext, parsed events and assets are
/// deliberately absent; the retry supplies its own accepted input.
#[derive(Debug, Clone)]
pub struct ReplayRetained {
    pub fingerprint: Fingerprint,
    pub decision: Decision,
    pub charges: Vec<Charge>,
    /// Corrected timestamps of the first admission, used for storage, the
    /// index TTL and the charge day even when a retry's clock correction moves.
    pub first_ts: DateTime<Utc>,
    pub last_ts: DateTime<Utc>,
    pub received_at: DateTime<Utc>,
}

/// One retained value. Both quota adapters share this type so the process has
/// one byte bound instead of one per adapter.
#[derive(Debug, Clone)]
pub enum Retained {
    Batch(BatchRetained),
    Record(RecordRetained),
    Replay(ReplayRetained),
}

/// One entry offered to [`Retention::retain`].
pub struct Entry {
    pub key: Key,
    pub value: Retained,
    pub expires: DateTime<Utc>,
}

/// A process-wide, byte-accounted LRU of retained quota decisions.
pub struct Retention {
    capacity: usize,
    metrics: Metrics,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    entries: HashMap<Key, Slot>,
    /// `tick -> key`, oldest first. A touch moves an entry to the newest tick.
    lru: BTreeMap<u64, Key>,
    /// `(expires, seq) -> key`, so an expiry sweep pops only expired entries.
    expiry: BTreeMap<(DateTime<Utc>, u64), Key>,
    bytes: usize,
    tick: u64,
    seq: u64,
}

struct Slot {
    value: Retained,
    bytes: usize,
    tick: u64,
    seq: u64,
    expires: DateTime<Utc>,
}

impl Retention {
    pub fn new(capacity: usize, metrics: Metrics) -> Self {
        Self {
            capacity,
            metrics,
            state: Mutex::new(State::default()),
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Lower the byte bound and evict until the retained entries fit. Tests
    /// use it to drop metadata the evaluator's reservations still account for.
    pub fn shrink(&self, capacity: usize, now: DateTime<Utc>) {
        let mut state = self.lock();
        state.sweep(now);
        while state.bytes > capacity {
            let Some((_, oldest)) = state.lru.pop_first() else {
                break;
            };
            state.remove(&oldest);
        }
        let bytes = state.bytes;
        drop(state);
        self.report(bytes);
    }

    /// Accounted bytes of every retained entry, expired or not. Expired
    /// entries are still resident until the next lookup or insertion sweeps
    /// them, so counting them keeps the gauge honest about held memory.
    pub fn retained_bytes(&self) -> usize {
        self.lock().bytes
    }

    /// The retained batch projection for `key`, touching it in LRU order.
    pub fn batch(&self, key: &Key, now: DateTime<Utc>) -> Option<BatchRetained> {
        match self.get(key, now) {
            Some(Retained::Batch(batch)) => Some(batch),
            Some(Retained::Record(_) | Retained::Replay(_)) | None => None,
        }
    }

    /// The retained record identity for `key`, touching it in LRU order.
    pub fn record(&self, key: &Key, now: DateTime<Utc>) -> Option<RecordRetained> {
        match self.get(key, now) {
            Some(Retained::Record(record)) => Some(record),
            Some(Retained::Batch(_) | Retained::Replay(_)) | None => None,
        }
    }

    /// The retained replay admission for `key`, touching it in LRU order.
    pub fn replay(&self, key: &Key, now: DateTime<Utc>) -> Option<ReplayRetained> {
        match self.get(key, now) {
            Some(Retained::Replay(replay)) => Some(replay),
            Some(Retained::Batch(_) | Retained::Record(_)) | None => None,
        }
    }

    /// Insert or replace `entries`, then evict the least recently used
    /// entries until the accounting fits [`Self::capacity`]. An entry larger
    /// than the whole budget is not retained; the caller's admission still
    /// stands and its retry is a new admission.
    pub fn retain(&self, entries: Vec<Entry>, now: DateTime<Utc>) {
        let mut state = self.lock();
        state.sweep(now);
        for entry in entries {
            state.insert(self.capacity, entry);
        }
        let bytes = state.bytes;
        drop(state);
        self.report(bytes);
    }

    fn get(&self, key: &Key, now: DateTime<Utc>) -> Option<Retained> {
        let mut state = self.lock();
        let swept = state.sweep(now);
        let value = state.touch(key);
        let bytes = state.bytes;
        drop(state);
        if swept {
            self.report(bytes);
        }
        value
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn report(&self, bytes: usize) {
        self.metrics
            .record_quota_retained_bytes(u64::try_from(bytes).unwrap_or(u64::MAX));
    }

    /// Every retained key and value, for tests that prove no payload is kept.
    #[doc(hidden)]
    pub fn debug_entries(&self) -> Vec<String> {
        self.lock()
            .entries
            .iter()
            .map(|(key, slot)| format!("{key:?} {:?}", slot.value))
            .collect()
    }
}

impl State {
    /// Drops every entry whose expiry is at or before `now`. Returns whether
    /// anything was removed; the expiry index orders the scan, so a call with
    /// nothing expired is O(1).
    fn sweep(&mut self, now: DateTime<Utc>) -> bool {
        let mut removed = false;
        while let Some((&(expires, _), _)) = self.expiry.first_key_value() {
            if expires > now {
                break;
            }
            let Some((_, key)) = self.expiry.pop_first() else {
                break;
            };
            self.remove(&key);
            removed = true;
        }
        removed
    }

    /// Marks `key` as the most recently used entry and returns its value.
    fn touch(&mut self, key: &Key) -> Option<Retained> {
        let tick = self.next_tick();
        let previous = {
            let slot = self.entries.get_mut(key)?;
            std::mem::replace(&mut slot.tick, tick)
        };
        self.lru.remove(&previous);
        self.lru.insert(tick, key.clone());
        self.entries.get(key).map(|slot| slot.value.clone())
    }

    fn insert(&mut self, capacity: usize, entry: Entry) {
        self.remove(&entry.key);
        let bytes = accounted(&entry.key, &entry.value);
        if bytes > capacity {
            return;
        }
        let tick = self.next_tick();
        self.seq = self.seq.wrapping_add(1);
        let seq = self.seq;
        self.expiry.insert((entry.expires, seq), entry.key.clone());
        self.lru.insert(tick, entry.key.clone());
        self.bytes += bytes;
        self.entries.insert(
            entry.key,
            Slot {
                value: entry.value,
                bytes,
                tick,
                seq,
                expires: entry.expires,
            },
        );
        while self.bytes > capacity {
            let Some((_, oldest)) = self.lru.pop_first() else {
                break;
            };
            self.remove(&oldest);
        }
    }

    fn remove(&mut self, key: &Key) -> Option<Slot> {
        let slot = self.entries.remove(key)?;
        debug_assert!(self.bytes >= slot.bytes);
        self.bytes = self.bytes.saturating_sub(slot.bytes);
        self.lru.remove(&slot.tick);
        self.expiry.remove(&(slot.expires, slot.seq));
        Some(slot)
    }

    fn next_tick(&mut self) -> u64 {
        self.tick = self.tick.wrapping_add(1);
        self.tick
    }
}

/// Accounted bytes of one retained entry: its slot, the copies of its key in
/// the LRU and expiry indexes, and the heap it owns. This bounds retained
/// metadata, not allocator overhead; the original payload never appears here.
fn accounted(key: &Key, value: &Retained) -> usize {
    let key_heap = match key {
        Key::Batch {
            ch_project, batch, ..
        } => ch_project.capacity() + batch.capacity(),
        Key::Record {
            ch_project,
            identity,
            ..
        } => {
            ch_project.capacity()
                + match identity {
                    Contribution::Replay(object) => object.capacity(),
                    _ => 0,
                }
        }
        Key::Replay { ch_project, .. } => ch_project.capacity(),
    };
    let value_heap = match value {
        Retained::Batch(batch) => {
            batch.charges.capacity() * size_of::<Charge>()
                + batch.reasons.capacity() * size_of::<WarningReason>()
        }
        Retained::Record(_) => 0,
        Retained::Replay(replay) => {
            replay.charges.capacity() * size_of::<Charge>()
                + replay
                    .charges
                    .iter()
                    .map(|charge| match &charge.identity {
                        Contribution::Replay(object) => object.capacity(),
                        _ => 0,
                    })
                    .sum::<usize>()
        }
    };
    size_of::<Slot>() + 3 * (size_of::<Key>() + key_heap) + value_heap
}

#[cfg(test)]
mod tests {
    use crate::quota::Counters;

    use std::sync::Arc;

    use super::*;

    fn at(secs: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(secs, 0).unwrap()
    }

    fn project() -> Uuid {
        Uuid::nil()
    }

    fn record_key(id: u128) -> Key {
        Key::record(project(), "p", Contribution::Event(Uuid::from_u128(id)))
    }

    fn record(id: u128, payload: u8, ts: DateTime<Utc>, expires: DateTime<Utc>) -> Entry {
        Entry {
            key: record_key(id),
            value: Retained::Record(RecordRetained {
                payload: Fingerprint::of(&[payload]),
                ts,
                expires,
            }),
            expires,
        }
    }

    fn gauge(metrics: &Metrics) -> u64 {
        metrics
            .snapshot()
            .gauge("turmeric.ingest.quota_retained_bytes", &[])
    }

    #[test]
    fn entries_expire_at_their_instant() {
        let metrics = Metrics::in_memory();
        let retention = Retention::new(1 << 20, metrics.clone());
        let expires = at(100);
        retention.retain(vec![record(0, 1, at(0), expires)], at(0));
        assert!(retention.record(&record_key(0), at(99)).is_some());
        assert!(retention.record(&record_key(0), expires).is_none());
        assert_eq!(retention.retained_bytes(), 0);
        assert_eq!(gauge(&metrics), 0);
    }

    #[test]
    fn byte_pressure_evicts_the_least_recently_used() {
        let sample = {
            let probe = Retention::new(1 << 20, Metrics::in_memory());
            probe.retain(vec![record(0, 1, at(0), at(100))], at(0));
            probe.retained_bytes()
        };
        let retention = Retention::new(2 * sample, Metrics::in_memory());
        retention.retain(
            vec![record(1, 1, at(0), at(100)), record(2, 2, at(0), at(100))],
            at(0),
        );
        assert!(retention.record(&record_key(2), at(1)).is_some());
        assert!(retention.record(&record_key(1), at(1)).is_some());
        retention.retain(vec![record(3, 3, at(1), at(100))], at(1));
        // `1` was touched after `2`, so `2` is the least recently used.
        assert!(retention.record(&record_key(1), at(2)).is_some());
        assert!(retention.record(&record_key(2), at(2)).is_none());
        assert!(retention.record(&record_key(3), at(2)).is_some());
        assert!(retention.retained_bytes() <= retention.capacity());
    }

    #[test]
    fn an_entry_larger_than_the_budget_is_not_retained() {
        let retention = Retention::new(1, Metrics::in_memory());
        retention.retain(vec![record(0, 1, at(0), at(100))], at(0));
        assert_eq!(retention.retained_bytes(), 0);
        assert!(retention.record(&record_key(0), at(1)).is_none());
    }

    #[test]
    fn a_retained_batch_reports_its_bytes() {
        let metrics = Metrics::in_memory();
        let retention = Arc::new(Retention::new(1 << 20, metrics.clone()));
        retention.retain(
            vec![Entry {
                key: Key::batch(project(), "p", "batch"),
                value: Retained::Batch(BatchRetained {
                    fingerprint: Fingerprint::of(b"logical"),
                    decision: Decision::Accepted,
                    charges: vec![],
                    reasons: vec![WarningReason::NetworkBodiesRemoved],
                    received_at: at(5),
                }),
                expires: at(100),
            }],
            at(0),
        );
        assert!(retention.retained_bytes() > 0);
        assert_eq!(gauge(&metrics), retention.retained_bytes() as u64);
        assert!(
            retention
                .debug_entries()
                .join("\n")
                .contains("BatchRetained")
        );
    }

    #[test]
    fn reported_bytes_track_expiry_and_eviction() {
        let metrics = Metrics::in_memory();
        let retention = Retention::new(1 << 20, metrics.clone());
        assert_eq!(gauge(&metrics), 0);
        retention.retain(vec![record(0, 1, at(0), at(10))], at(0));
        assert_eq!(gauge(&metrics), retention.retained_bytes() as u64);
        assert!(gauge(&metrics) > 0);
        // The sweep on lookup drops the entry and lowers the gauge.
        assert!(retention.record(&record_key(0), at(10)).is_none());
        assert_eq!(gauge(&metrics), 0);
    }

    #[test]
    fn a_retained_replay_is_one_variant_and_reports_its_bytes() {
        let retention = Retention::new(1 << 20, Metrics::in_memory());
        let key = Key::replay(project(), "p", Uuid::from_u128(9));
        let fingerprint = Fingerprint::of(b"logical");
        retention.retain(
            vec![Entry {
                key: key.clone(),
                value: Retained::Replay(ReplayRetained {
                    fingerprint,
                    decision: Decision::Accepted,
                    charges: vec![Charge::at(
                        Contribution::Replay("replay/k".into()),
                        fingerprint,
                        at(5),
                        Counters::default(),
                    )],
                    first_ts: at(5),
                    last_ts: at(6),
                    received_at: at(7),
                }),
                expires: at(100),
            }],
            at(0),
        );
        let replay = retention.replay(&key, at(1)).expect("retained replay");
        assert_eq!(replay.first_ts, at(5));
        assert_eq!(replay.received_at, at(7));
        assert!(retention.batch(&key, at(1)).is_none());
        assert!(retention.record(&key, at(1)).is_none());
        assert!(retention.retained_bytes() > 0);
    }
}

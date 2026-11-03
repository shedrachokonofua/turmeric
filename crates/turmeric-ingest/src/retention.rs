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
//!
//! A shred is the same drop, aimed at one session. Replay entries are also
//! indexed by `(ch_project, session_id)`, taken from the chunk object key, so
//! [`Retention::evict_replay_session`] removes every retained chunk of that
//! session without reading a payload. Batch and record entries are not in
//! that index. The index holds the same key the LRU already stores, never
//! plaintext.
//!
//! A shred also leaves one [`Key::Shredded`] marker entry in this same budget,
//! so an admission that raced the notice is dropped after it inserts. The
//! marker is byte-accounted and gauged like any entry, expires with the
//! retention window, and is evicted under budget pressure: notices cannot
//! grow state outside the budget.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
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
    /// A shredded session's marker: one notice, one budgeted entry. Ids only.
    Shredded { ch_project: String, session: String },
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

    pub fn shredded(ch_project: &str, session: &str) -> Self {
        Self::Shredded {
            ch_project: ch_project.to_owned(),
            session: session.to_owned(),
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
    /// The session of one applied shred notice. Ids only, never plaintext;
    /// the value is empty because the notice carries nothing else.
    Shredded,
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
    /// `(ch_project, session_id) -> replay keys`. Built from the chunk object
    /// key, so a shred can drop one session without scanning every entry.
    replay_sessions: HashMap<(String, String), HashSet<Key>>,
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

    /// Drops every retained replay entry for one session and reports the
    /// resulting byte gauge. Batch and record entries stay. A session with
    /// nothing retained is a no-op, so a notice that arrives after expiry, or
    /// on a replica that never admitted the session, changes nothing.
    ///
    /// The session id comes from the chunk object key
    /// (`replay/{project}/{session}/…`). An entry whose charge is not a chunk
    /// under that shape is not indexed and therefore not removed.
    pub fn evict_replay_session(&self, ch_project: &str, session_id: &str, now: DateTime<Utc>) {
        let mut state = self.lock();
        state.sweep(now);
        let keys = state
            .replay_sessions
            .remove(&(ch_project.to_owned(), session_id.to_owned()))
            .unwrap_or_default();
        for key in keys {
            state.remove(&key);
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
            Some(Retained::Record(_) | Retained::Replay(_) | Retained::Shredded) | None => None,
        }
    }

    /// The retained record identity for `key`, touching it in LRU order.
    pub fn record(&self, key: &Key, now: DateTime<Utc>) -> Option<RecordRetained> {
        match self.get(key, now) {
            Some(Retained::Record(record)) => Some(record),
            Some(Retained::Batch(_) | Retained::Replay(_) | Retained::Shredded) | None => None,
        }
    }

    /// The retained replay admission for `key`, touching it in LRU order.
    pub fn replay(&self, key: &Key, now: DateTime<Utc>) -> Option<ReplayRetained> {
        match self.get(key, now) {
            Some(Retained::Replay(replay)) => Some(replay),
            Some(Retained::Batch(_) | Retained::Record(_) | Retained::Shredded) | None => None,
        }
    }

    /// Whether the shred marker for `key` is still retained, touching it in
    /// LRU order. The marker is one budgeted entry: it expires with the
    /// retention window and pressure evicts it like any other entry.
    pub fn shredded(&self, key: &Key, now: DateTime<Utc>) -> bool {
        matches!(self.get(key, now), Some(Retained::Shredded))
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
        self.index_replay(&entry.key, &entry.value);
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
        self.unindex_replay(key, &slot.value);
        Some(slot)
    }

    fn index_replay(&mut self, key: &Key, value: &Retained) {
        let Retained::Replay(replay) = value else {
            return;
        };
        let Key::Replay { ch_project, .. } = key else {
            return;
        };
        let Some(session_id) = replay_session(replay) else {
            return;
        };
        self.replay_sessions
            .entry((ch_project.clone(), session_id))
            .or_default()
            .insert(key.clone());
    }

    fn unindex_replay(&mut self, key: &Key, value: &Retained) {
        let Retained::Replay(replay) = value else {
            return;
        };
        let Key::Replay { ch_project, .. } = key else {
            return;
        };
        let Some(session_id) = replay_session(replay) else {
            return;
        };
        let index = (ch_project.clone(), session_id);
        let Some(keys) = self.replay_sessions.get_mut(&index) else {
            return;
        };
        keys.remove(key);
        if keys.is_empty() {
            self.replay_sessions.remove(&index);
        }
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
        Key::Shredded {
            ch_project,
            session,
        } => ch_project.capacity() + session.capacity(),
    };
    // A shred index holds one more copy of a replay key, plus the session id
    // it was built from. Unindexed entries (batch, record, a replay charge
    // that is not a chunk key) add nothing.
    let session_index = replay_session_of(key, value)
        .map(|session| size_of::<Key>() + key_heap + session.capacity())
        .unwrap_or(0);
    let value_heap = match value {
        Retained::Batch(batch) => {
            batch.charges.capacity() * size_of::<Charge>()
                + batch.reasons.capacity() * size_of::<WarningReason>()
        }
        Retained::Record(_) | Retained::Shredded => 0,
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
    size_of::<Slot>() + 3 * (size_of::<Key>() + key_heap) + value_heap + session_index
}

fn replay_session_of(key: &Key, value: &Retained) -> Option<String> {
    let Retained::Replay(replay) = value else {
        return None;
    };
    let Key::Replay { .. } = key else {
        return None;
    };
    replay_session(replay)
}

/// `replay/{project}/{session}/…` from a retained chunk charge. `None` when
/// the charge is not a chunk under that shape, so a malformed identity is
/// never indexed and a shred cannot match it by accident.
fn replay_session(replay: &ReplayRetained) -> Option<String> {
    let object = replay
        .charges
        .iter()
        .find_map(|charge| match &charge.identity {
            Contribution::Replay(object) => Some(object.as_str()),
            _ => None,
        })?;
    let mut parts = object.split('/');
    if parts.next()? != "replay" {
        return None;
    }
    let _project = parts.next()?;
    let session = parts.next()?;
    if session.is_empty() || parts.next().is_none() {
        return None;
    }
    Some(session.to_owned())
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

    fn replay_entry(chunk: u128, session: &str, project_key: &str) -> (Key, Entry) {
        let key = Key::replay(project(), project_key, Uuid::from_u128(chunk));
        let fingerprint = Fingerprint::of(session.as_bytes());
        let entry = Entry {
            key: key.clone(),
            value: Retained::Replay(ReplayRetained {
                fingerprint,
                decision: Decision::Accepted,
                charges: vec![Charge::at(
                    Contribution::Replay(format!(
                        "replay/{project_key}/{session}/00000000-{chunk}"
                    )),
                    fingerprint,
                    at(5),
                    Counters::default(),
                )],
                first_ts: at(5),
                last_ts: at(6),
                received_at: at(7),
            }),
            expires: at(100),
        };
        (key, entry)
    }

    #[test]
    fn shredding_one_session_drops_its_replay_entries_and_nothing_else() {
        let metrics = Metrics::in_memory();
        let retention = Retention::new(1 << 20, metrics.clone());
        let (gone, gone_entry) = replay_entry(1, "session-a", "p");
        let (also_gone, also_entry) = replay_entry(2, "session-a", "p");
        let (kept, kept_entry) = replay_entry(3, "session-b", "p");
        let (other_project, other_entry) = replay_entry(4, "session-a", "q");
        retention.retain(
            vec![
                gone_entry,
                also_entry,
                kept_entry,
                other_entry,
                record(9, 1, at(0), at(100)),
            ],
            at(0),
        );
        let before = retention.retained_bytes();
        retention.evict_replay_session("p", "session-a", at(1));
        assert!(retention.replay(&gone, at(1)).is_none());
        assert!(retention.replay(&also_gone, at(1)).is_none());
        assert!(retention.replay(&kept, at(1)).is_some());
        assert!(retention.replay(&other_project, at(1)).is_some());
        assert!(retention.record(&record_key(9), at(1)).is_some());
        let after = retention.retained_bytes();
        assert!(after < before);
        assert_eq!(gauge(&metrics), after as u64);
        // A second notice, and one for a session never retained, change nothing.
        retention.evict_replay_session("p", "session-a", at(1));
        retention.evict_replay_session("p", "never", at(1));
        assert_eq!(retention.retained_bytes(), after);
        assert_eq!(gauge(&metrics), after as u64);
    }

    #[test]
    fn a_shred_marker_is_one_budgeted_entry_that_expires() {
        let metrics = Metrics::in_memory();
        let retention = Retention::new(1 << 20, metrics.clone());
        let marker = Key::shredded("p", "session-a");
        let before = retention.retained_bytes();
        retention.retain(
            vec![Entry {
                key: marker.clone(),
                value: Retained::Shredded,
                expires: at(100),
            }],
            at(1),
        );
        let with_marker = retention.retained_bytes();
        assert!(with_marker > before);
        assert_eq!(gauge(&metrics), with_marker as u64);
        assert!(retention.shredded(&marker, at(2)));
        // A repeated notice refreshes the same entry, not a second one.
        retention.retain(
            vec![Entry {
                key: marker.clone(),
                value: Retained::Shredded,
                expires: at(100),
            }],
            at(3),
        );
        assert_eq!(retention.retained_bytes(), with_marker);
        // The session's own eviction drops replay entries, not the marker.
        let (gone, gone_entry) = replay_entry(1, "session-a", "p");
        retention.retain(vec![gone_entry], at(4));
        retention.evict_replay_session("p", "session-a", at(5));
        assert!(retention.replay(&gone, at(5)).is_none());
        assert!(retention.shredded(&marker, at(5)));
        // The marker expires with the retention window like any entry.
        assert!(!retention.shredded(&marker, at(101)));
        assert!(retention.retained_bytes() < with_marker);
        assert!(retention.batch(&marker, at(2)).is_none());
        assert!(retention.replay(&marker, at(2)).is_none());
    }

    #[test]
    fn budget_pressure_evicts_shred_markers_like_any_entry() {
        let probe = Retention::new(usize::MAX, Metrics::in_memory());
        probe.retain(
            vec![Entry {
                key: Key::shredded("p", "session-a"),
                value: Retained::Shredded,
                expires: at(100),
            }],
            at(0),
        );
        // The accounted bytes of exactly one marker.
        let one_marker = probe.retained_bytes();
        let metrics = Metrics::in_memory();
        let retention = Retention::new(one_marker, metrics.clone());
        let old = Key::shredded("p", "session-a");
        retention.retain(
            vec![Entry {
                key: old.clone(),
                value: Retained::Shredded,
                expires: at(100),
            }],
            at(1),
        );
        assert!(retention.shredded(&old, at(1)));
        let fresh = Key::shredded("p", "session-b");
        retention.retain(
            vec![Entry {
                key: fresh.clone(),
                value: Retained::Shredded,
                expires: at(100),
            }],
            at(2),
        );
        // The second marker LRU-evicts the first: markers live inside the
        // byte bound, not outside it.
        assert!(!retention.shredded(&old, at(3)));
        assert!(retention.shredded(&fresh, at(3)));
        assert_eq!(retention.retained_bytes(), one_marker);
        assert_eq!(gauge(&metrics), one_marker as u64);
    }
}

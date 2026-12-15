//! Person erasure (spec §9, §17).
//!
//! The API process runs this next to the query runner: it already holds the
//! writer ClickHouse client and object storage. A request is leased from
//! Postgres. The first lease resolves linked distinct ids from
//! `person_distinct_id` FINAL and shreds every session key immediately, before
//! `delete_after`. It then waits, still recorded at phase `events`, until that
//! time. The next lease lightweight-deletes event, network, error and vital
//! rows and lists any identity linked since. The identity finalization
//! rechecks the closure under the writer's project lock, adds every newly
//! linked id, and only removes the mappings once a pass has shredded and
//! deleted for that grown set. A link committed between passes is therefore
//! handled in the same request instead of losing its events and replay with
//! its mapping.
//!
//! A lost lease or a restart resumes from the recorded phase. The lease after
//! the window resolves again, so a link added while the request waited is
//! shredded too, and the delete does not depend on rows an earlier attempt
//! already removed.

use std::future::Future;
use std::time::Duration;

use chrono::{DateTime, Utc};
use clickhouse::Row;
use serde::Deserialize;
use tokio::sync::watch;
use tracing::Instrument as _;
use turmeric_control::{Control, ErasureLease, ErasurePhase, ErasureSubjectKind, PgListener};
use turmeric_objects::Storage;
use turmeric_store::identity::identity_hash;
use uuid::Uuid;

use crate::replay_shred;

/// How long one lease is held. Renewal happens at half of this.
pub const DEFAULT_LEASE_TTL: Duration = Duration::from_secs(30);
/// Bound on waiting for the next notification. A window opening sends none,
/// and a listener that is down receives none, so the loop also polls.
pub const POLL_INTERVAL: Duration = Duration::from_secs(2);
/// ClickHouse `max_query_size` headroom: one IN list of this many bound ids.
const IDS_PER_QUERY: usize = 256;
/// Sessions one lease shreds before releasing to another request. An ingest
/// key can create unbounded sessions under one id; the batch keeps one
/// tenant's erase from holding the runner indefinitely.
const SHRED_BATCH: usize = 1024;

/// Test rendezvous between the row deletes and the identity finalization
/// recheck. Production never sets it.
pub struct FinalizeGate {
    pub reached: std::sync::Arc<tokio::sync::Barrier>,
    pub proceed: std::sync::Arc<tokio::sync::Barrier>,
}

/// What one API process needs to run erasures.
pub struct Runner {
    control: Control,
    /// Writer/admin client. Lightweight deletes and identity writes need it;
    /// a project reader is readonly and cannot delete.
    writer: clickhouse::Client,
    objects: Option<Storage>,
    nats: Option<async_nats::Client>,
    owner: String,
    lease_ttl: Duration,
    finalize_gate: Option<FinalizeGate>,
}

#[derive(Row, Deserialize)]
struct SessionRow {
    session_id: String,
}

#[derive(Row, Deserialize)]
struct CountRow {
    n: u64,
}

impl Runner {
    pub fn new(
        control: Control,
        writer: clickhouse::Client,
        objects: Option<Storage>,
        nats: Option<async_nats::Client>,
        owner: impl Into<String>,
        lease_ttl: Duration,
    ) -> Self {
        Self {
            control,
            writer,
            objects,
            nats,
            owner: owner.into(),
            lease_ttl,
            finalize_gate: None,
        }
    }

    /// Pauses after the row deletes, before the identity finalization recheck.
    /// The service test uses it to link a new distinct id deterministically in
    /// the gap the recheck must close.
    pub fn with_finalize_gate(mut self, gate: FinalizeGate) -> Self {
        self.finalize_gate = Some(gate);
        self
    }

    /// Claim and run until `shutdown` resolves. A lease held at shutdown is
    /// left to expire; the next process resumes from the recorded phase.
    pub async fn run(self, shutdown: impl Future<Output = ()> + Send) {
        let (stop_tx, stop_rx) = watch::channel(false);
        let runner = std::sync::Arc::new(self);
        let worker = tokio::spawn({
            let runner = std::sync::Arc::clone(&runner);
            async move { runner.serve(stop_rx).await }
        });
        shutdown.await;
        let _ = stop_tx.send(true);
        let _ = worker.await;
    }

    async fn serve(self: std::sync::Arc<Self>, mut stop: watch::Receiver<bool>) {
        // Claim before subscribing. A request created before this process
        // started has already sent its notification, and a listener opened
        // first would consume a notification for a claim that has not run.
        let mut listener = None;
        loop {
            if *stop.borrow() {
                return;
            }
            match self
                .control
                .claim_erasure(&self.owner, self.lease_ttl)
                .await
            {
                Ok(Some(lease)) => {
                    if let Err(error) = self.execute(lease).await {
                        tracing::warn!(error = %error, "erasure: attempt failed");
                    }
                }
                Ok(None) => self.idle(&mut stop, &mut listener).await,
                Err(error) => {
                    tracing::warn!(error = %error, "erasure: claim failed");
                    self.idle(&mut stop, &mut listener).await;
                }
            }
        }
    }

    async fn idle(&self, stop: &mut watch::Receiver<bool>, listener: &mut Option<PgListener>) {
        // A notification sent before this process subscribed is gone, and a
        // window opening sends none. The poll bounds both, the same way the
        // query runner's fallback does. The listener only wakes sooner.
        if listener.is_none() {
            *listener = self.control.erasure_listener().await.ok();
        }
        let failed = async {
            if let Some(listener) = listener.as_mut() {
                listener.recv().await.is_err()
            } else {
                std::future::pending::<bool>().await
            }
        };
        tokio::select! {
            _ = stop.changed() => {}
            failed = failed => {
                if failed {
                    *listener = None;
                }
            }
            _ = tokio::time::sleep(POLL_INTERVAL) => {}
        }
    }

    async fn execute(&self, mut lease: ErasureLease) -> anyhow::Result<()> {
        let project = self.project(&lease.project_id).await?;
        let span = tracing::info_span!("erasure", id = %lease.id, project = %project.ch_project_id);
        self.execute_project(&mut lease, &project)
            .instrument(span)
            .await
    }

    async fn execute_project(
        &self,
        lease: &mut ErasureLease,
        project: &turmeric_control::Project,
    ) -> anyhow::Result<()> {
        let ch = project.ch_project_id.as_str();
        if (lease.phase == ErasurePhase::ReplayKeys || lease.resolved_ids.is_empty())
            && !self.resolve_and_shred(lease, ch).await?
        {
            self.release_lease(lease).await?;
            return Ok(());
        }
        if Utc::now() < lease.delete_after {
            // Replay keys are already gone. Release the lease but keep phase
            // `events`, so the next claim waits until the window and does not
            // shred again. Failing the request here would be wrong: the work
            // is waiting, not broken.
            self.control
                .save_erasure_progress(
                    lease,
                    ErasurePhase::Events,
                    &lease.resolved_ids,
                    &lease.session_ids,
                    &lease.counts,
                )
                .await?;
            self.release_lease(lease).await?;
            return Ok(());
        }
        // Resolve again and shred anything added during the wait, then delete.
        if !self.resolve_and_shred(lease, ch).await? {
            self.release_lease(lease).await?;
            return Ok(());
        }
        self.delete_rows(lease, ch).await?;
        if let Some(gate) = &self.finalize_gate {
            gate.reached.wait().await;
            gate.proceed.wait().await;
        }
        // The identity write lock serializes `$identify`. Recheck under it:
        // an id linked after the deletes above must have its rows and replay
        // erased before its mapping is removed, and an id linked while that
        // erase runs must be caught by the next pass.
        while self.link_and_erase_identity(lease, ch).await? {
            if !self.locked_pass(lease, ch).await? {
                self.release_lease(lease).await?;
                return Ok(());
            }
            self.delete_rows(lease, ch).await?;
        }
        self.invalidate_results(lease).await?;
        self.control.complete_erasure(lease, &lease.counts).await?;
        Ok(())
    }

    /// Resolves the closure and lists its sessions, then shreds the next
    /// bounded batch. `false` means more sessions remain and the caller must
    /// release the lease so another request can run.
    async fn resolve_and_shred(&self, lease: &mut ErasureLease, ch: &str) -> anyhow::Result<bool> {
        let seeds = if lease.resolved_ids.is_empty() {
            vec![lease.subject.clone()]
        } else {
            lease.resolved_ids.clone()
        };
        let mut tx = self.control.pool().begin().await?;
        turmeric_store::identity::lock_project(&mut tx, ch).await?;
        let ids = turmeric_store::identity::linked_distinct_ids(&self.writer, ch, &seeds).await?;
        let found = self.sessions(ch, &ids).await?;
        lease.resolved_ids = ids;
        lease.counts.distinct_ids = u32::try_from(lease.resolved_ids.len()).unwrap_or(u32::MAX);
        for session in found {
            if !lease.session_ids.contains(&session) {
                lease.session_ids.push(session);
            }
        }
        lease.counts.sessions = u32::try_from(lease.session_ids.len()).unwrap_or(u32::MAX);
        // Persist the grown arrays once, not on every shred: a project can
        // create arbitrarily many sessions under one id.
        self.control
            .save_erasure_progress(
                lease,
                lease.phase,
                &lease.resolved_ids,
                &lease.session_ids,
                &lease.counts,
            )
            .await?;
        // Commit before shredding. A transaction held across object storage
        // loses its connection, and the lock with it.
        tx.commit().await?;
        self.locked_pass(lease, ch).await
    }

    /// Shreds at most [`SHRED_BATCH`] sessions, renewing the lease per
    /// session. `false` leaves the phase at `replay_keys` so the next claim
    /// continues immediately; a project cannot monopolize the runner or
    /// rewrite the session array per shred.
    async fn locked_pass(&self, lease: &mut ErasureLease, ch: &str) -> anyhow::Result<bool> {
        self.checkpoint(lease).await?;
        let start = (lease.counts.replay_keys as usize).min(lease.session_ids.len());
        let end = start
            .saturating_add(SHRED_BATCH)
            .min(lease.session_ids.len());
        let pending: Vec<String> = lease.session_ids[start..end].to_vec();
        let mut shredded = lease.counts.replay_keys;
        for session in &pending {
            self.shred(ch, session).await?;
            shredded = shredded.saturating_add(1);
            lease.counts.replay_keys = shredded;
            self.checkpoint(lease).await?;
        }
        let complete = end == lease.session_ids.len();
        lease.phase = if complete {
            ErasurePhase::Events
        } else {
            ErasurePhase::ReplayKeys
        };
        self.checkpoint(lease).await?;
        Ok(complete)
    }

    async fn shred(&self, project: &str, session: &str) -> anyhow::Result<()> {
        if turmeric_objects::keys::replay_key(project, session, "key").is_err() {
            return Ok(());
        }
        let Some(objects) = &self.objects else {
            // A deployment without object storage has no replay keys, and an
            // event-only session is still erased: the row deletes that follow
            // do not depend on a key.
            return Ok(());
        };
        turmeric_objects::replay::shred_session(objects, project, session).await?;
        if let Some(nats) = &self.nats
            && let Err(error) = replay_shred::publish(nats, project, session).await
        {
            tracing::error!(error = %error, "erasure: replay shred notice failed");
        }
        Ok(())
    }

    async fn delete_rows(&self, lease: &mut ErasureLease, ch: &str) -> anyhow::Result<()> {
        let ids = lease.resolved_ids.clone();
        // A resumed attempt keeps a count it already stored. The table is
        // empty because the previous attempt deleted it, so recounting would
        // report zero for rows this request removed.
        lease.counts.events = self
            .delete_counted("turmeric.events", ch, &ids, lease.counts.events)
            .await?;
        self.checkpoint(lease).await?;
        lease.counts.network = self
            .delete_counted("turmeric.network", ch, &ids, lease.counts.network)
            .await?;
        self.checkpoint(lease).await?;
        lease.counts.errors = self
            .delete_counted("turmeric.errors", ch, &ids, lease.counts.errors)
            .await?;
        self.checkpoint(lease).await?;
        lease.counts.vitals = self
            .delete_counted("turmeric.vitals", ch, &ids, lease.counts.vitals)
            .await?;
        self.checkpoint(lease).await?;
        // The index carries the token user in plaintext. Shredding the key
        // does not remove it, so the index rows go with the rows.
        self.delete_replay_index(ch, &lease.session_ids).await?;
        self.checkpoint(lease).await?;
        self.delete_sessions(ch, &lease.session_ids).await?;
        self.checkpoint(lease).await?;
        self.control
            .save_erasure_progress(
                lease,
                ErasurePhase::Identity,
                &lease.resolved_ids,
                &lease.session_ids,
                &lease.counts,
            )
            .await?;
        lease.phase = ErasurePhase::Identity;
        Ok(())
    }
    /// Adds the rows this pass removed to the stored count. A resumed pass
    /// over rows already deleted removes zero, so the stored count is kept;
    /// a pass that grew the linked set adds its rows.
    async fn delete_counted(
        &self,
        table: &str,
        project: &str,
        ids: &[String],
        stored: u64,
    ) -> anyhow::Result<u64> {
        let removed = self.delete_table(table, project, ids).await?;
        Ok(stored.saturating_add(removed))
    }
    /// Removes the session aggregate for the shredded sessions. It is a
    /// separate table, so deleting the source rows does not retract it, and
    /// it still holds the distinct id and the entry and exit URLs.
    async fn delete_sessions(&self, project: &str, sessions: &[String]) -> anyhow::Result<()> {
        self.delete_sessions_from("turmeric.sessions", project, sessions)
            .await
    }

    /// Removes the replay index rows for the shredded sessions. The column
    /// `distinct_id` is the token user in plaintext; leaving the row would
    /// keep the person-to-session association until the table TTL.
    async fn delete_replay_index(&self, project: &str, sessions: &[String]) -> anyhow::Result<()> {
        self.delete_sessions_from("turmeric.replay_index", project, sessions)
            .await
    }

    async fn delete_sessions_from(
        &self,
        table: &str,
        project: &str,
        sessions: &[String],
    ) -> anyhow::Result<()> {
        for chunk in sessions.chunks(IDS_PER_QUERY) {
            if chunk.is_empty() {
                continue;
            }
            let placeholders = vec!["?"; chunk.len()].join(", ");
            let mut delete = self
                .writer
                .query(&format!(
                    "DELETE FROM {table} WHERE project_id = ? AND session_id IN ({placeholders}) \
                     SETTINGS mutations_sync = 2"
                ))
                .bind(project);
            for session in chunk {
                delete = delete.bind(session.as_str());
            }
            delete.execute().await?;
        }
        Ok(())
    }

    /// Lightweight delete, synchronous, of one table's rows for these ids.
    /// Counted before the delete so the stored count is the rows erasure
    /// removed, not a later read that would already be zero. A resumed attempt
    /// that already stored a nonzero count skips the table.
    async fn delete_table(
        &self,
        table: &str,
        project: &str,
        ids: &[String],
    ) -> anyhow::Result<u64> {
        if ids.is_empty() {
            return Ok(0);
        }
        let mut removed = 0u64;
        for chunk in ids.chunks(IDS_PER_QUERY) {
            let hashes: Vec<String> = chunk.iter().map(|id| identity_hash(id)).collect();
            let placeholders = vec!["?"; hashes.len()].join(", ");
            let count_sql = format!(
                "SELECT count() AS n FROM {table} WHERE project_id = ? AND hex(SHA256(distinct_id)) IN ({placeholders})"
            );
            let mut count = self.writer.query(&count_sql).bind(project);
            for hash in &hashes {
                count = count.bind(hash.as_str());
            }
            let rows = count.fetch_all::<CountRow>().await?;
            removed = removed.saturating_add(rows.first().map(|row| row.n).unwrap_or(0));
            let delete_sql = format!(
                "DELETE FROM {table} WHERE project_id = ? AND hex(SHA256(distinct_id)) IN ({placeholders}) \
                 SETTINGS mutations_sync = 2"
            );
            let mut delete = self.writer.query(&delete_sql).bind(project);
            for hash in &hashes {
                delete = delete.bind(hash.as_str());
            }
            delete.execute().await?;
        }
        Ok(removed)
    }

    /// Drops persisted successful query results after every pass, including a
    /// resumed attempt that already counted a drop. A job that read rows this
    /// attempt deletes may have succeeded after the earlier drop, and the
    /// spec's hook runs whenever the events phase changes observable rows.
    async fn invalidate_results(&self, lease: &mut ErasureLease) -> anyhow::Result<()> {
        for table in ["investigations", "findings", "ai_scanner_results"] {
            sqlx::query(&format!(
                "DELETE FROM {table} WHERE project_id=$1 AND session_id=ANY($2)"
            ))
            .bind(lease.project_id)
            .bind(&lease.session_ids)
            .execute(self.control.pool())
            .await?;
        }
        let dropped = self
            .control
            .invalidate_project_query_results(lease.project_id)
            .await?;
        lease.counts.query_results = lease
            .counts
            .query_results
            .saturating_add(u32::try_from(dropped).unwrap_or(u32::MAX));
        self.checkpoint(lease).await?;
        Ok(())
    }

    /// One identity pass under the writer's project lock.
    ///
    /// A live mapping linked since the last pass is added to `resolved_ids`
    /// and its sessions are listed; `true` tells the caller to shred and
    /// delete for the grown set before the next pass. With nothing new, the
    /// mappings are removed under the same lock, so an `$identify` cannot
    /// commit between the recheck and the removal.
    async fn link_and_erase_identity(
        &self,
        lease: &mut ErasureLease,
        ch: &str,
    ) -> anyhow::Result<bool> {
        let seeds = if lease.resolved_ids.is_empty() {
            vec![lease.subject.clone()]
        } else {
            lease.resolved_ids.clone()
        };
        let mut tx = self.control.pool().begin().await?;
        turmeric_store::identity::lock_project(&mut tx, ch).await?;
        let linked =
            turmeric_store::identity::linked_distinct_ids(&self.writer, ch, &seeds).await?;
        let new_ids: Vec<String> = linked
            .iter()
            .filter(|id| !lease.resolved_ids.contains(id))
            .cloned()
            .collect();
        if !new_ids.is_empty() {
            let found = self.sessions(ch, &new_ids).await?;
            lease.resolved_ids.extend(new_ids);
            lease.counts.distinct_ids = u32::try_from(lease.resolved_ids.len()).unwrap_or(u32::MAX);
            for session in found {
                if !lease.session_ids.contains(&session) {
                    lease.session_ids.push(session);
                }
            }
            lease.counts.sessions = u32::try_from(lease.session_ids.len()).unwrap_or(u32::MAX);
            self.control
                .save_erasure_progress(
                    lease,
                    ErasurePhase::Identity,
                    &lease.resolved_ids,
                    &lease.session_ids,
                    &lease.counts,
                )
                .await?;
            tx.commit().await?;
            return Ok(true);
        }
        let removed = turmeric_store::identity::erase_mappings(&self.writer, ch, &linked).await?;
        tx.commit().await?;
        lease.counts.identity = lease.counts.identity.saturating_add(removed);
        self.checkpoint(lease).await?;
        Ok(false)
    }

    async fn sessions(&self, project: &str, ids: &[String]) -> anyhow::Result<Vec<String>> {
        let mut sessions = std::collections::BTreeSet::new();
        for chunk in ids.chunks(IDS_PER_QUERY) {
            let hashes: Vec<String> = chunk.iter().map(|id| identity_hash(id)).collect();
            let placeholders = vec!["?"; hashes.len()].join(", ");
            let list = format!("hex(SHA256(distinct_id)) IN ({placeholders})");
            let sql = format!(
                "SELECT DISTINCT session_id FROM turmeric.events \
                 WHERE project_id = ? AND {list} AND session_id != '' \
                 UNION DISTINCT \
                 SELECT DISTINCT session_id FROM turmeric.network \
                 WHERE project_id = ? AND {list} AND session_id != '' \
                 UNION DISTINCT \
                 SELECT DISTINCT session_id FROM turmeric.errors \
                 WHERE project_id = ? AND {list} AND session_id != '' \
                 UNION DISTINCT \
                 SELECT DISTINCT session_id FROM turmeric.vitals \
                 WHERE project_id = ? AND {list} AND session_id != '' \
                 UNION DISTINCT \
                 SELECT DISTINCT session_id FROM turmeric.replay_index \
                 WHERE project_id = ? AND {list} AND session_id != '' \
                 UNION DISTINCT \
                 SELECT session_id FROM ( \
                     SELECT session_id, argMaxMerge(distinct_id) AS distinct_id \
                     FROM turmeric.sessions WHERE project_id = ? AND session_id != '' \
                     GROUP BY session_id \
                 ) WHERE hex(SHA256(distinct_id)) IN ({placeholders})"
            );
            let mut query = self.writer.query(&sql);
            for _ in 0..6 {
                query = query.bind(project);
                for hash in &hashes {
                    query = query.bind(hash.as_str());
                }
            }
            for row in query.fetch_all::<SessionRow>().await? {
                if !row.session_id.is_empty() {
                    sessions.insert(row.session_id);
                }
            }
        }
        Ok(sessions.into_iter().collect())
    }

    /// Records phase and counts and extends the lease. The id and session
    /// arrays are written only when discovery grows them, not per shred.
    async fn checkpoint(&self, lease: &mut ErasureLease) -> anyhow::Result<()> {
        self.control
            .save_erasure_counts(lease, lease.phase, &lease.counts, self.lease_ttl)
            .await?;
        Ok(())
    }

    /// Returns the lease without failing the request. Phase is whatever the
    /// last checkpoint recorded; attempts already counted are kept. Used both
    /// before the window and when a shred batch yields to other requests.
    async fn release_lease(&self, lease: &ErasureLease) -> anyhow::Result<()> {
        self.control.release_erasure(lease).await?;
        Ok(())
    }

    async fn project(&self, id: &Uuid) -> anyhow::Result<turmeric_control::Project> {
        self.control
            .read_project(*id)
            .await
            .map(|row| row.project)
            .map_err(Into::into)
    }
}

/// When the next off-peak window opens, in UTC.
///
/// `start` and `end` are minutes from UTC midnight, `end` exclusive. A window
/// that wraps midnight (`start > end`) is the evening through the next
/// morning. `now` already inside the window returns `now`, so event deletes
/// may start immediately.
pub fn next_window(now: DateTime<Utc>, start: u16, end: u16) -> DateTime<Utc> {
    let minute = u16::try_from(now.timestamp().rem_euclid(86_400) / 60).unwrap_or(0);
    let inside = if start <= end {
        minute >= start && minute < end
    } else {
        minute >= start || minute < end
    };
    if inside {
        return now;
    }
    let day = if minute < start {
        now.date_naive()
    } else {
        now.date_naive() + chrono::TimeDelta::days(1)
    };
    let hour = u32::from(start) / 60;
    let min = u32::from(start) % 60;
    day.and_hms_opt(hour, min, 0)
        .map(|naive| naive.and_utc())
        .unwrap_or(now)
}

/// Subject the HTTP body named. Exactly one of the two is set.
pub fn subject_of(
    distinct_id: Option<&str>,
    person_id: Option<&str>,
) -> Option<(ErasureSubjectKind, String)> {
    // Ingest stores the id verbatim. Trimming would erase a different id.
    match (distinct_id, person_id) {
        (Some(id), None) if !id.is_empty() => Some((ErasureSubjectKind::DistinctId, id.to_owned())),
        (None, Some(id)) if !id.is_empty() => Some((ErasureSubjectKind::PersonId, id.to_owned())),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone as _;

    use super::*;

    #[test]
    fn the_window_is_the_next_utc_block() {
        let at = |hour, minute| Utc.with_ymd_and_hms(2026, 11, 18, hour, minute, 0).unwrap();
        // Inside 02:00-06:00: deletes may start now.
        assert_eq!(next_window(at(3, 30), 120, 360), at(3, 30));
        // Before it: today's start.
        assert_eq!(next_window(at(1, 0), 120, 360), at(2, 0));
        // After it: tomorrow's start.
        assert_eq!(
            next_window(at(6, 0), 120, 360),
            at(2, 0) + chrono::TimeDelta::days(1)
        );
    }
}

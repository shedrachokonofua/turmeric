//! Production [`Source`] for ingest quota decisions: live Postgres settings
//! plus ClickHouse evidence.

use turmeric_control::Control;
use turmeric_protocol::usage::{
    Contribution, DayRange, Evidence, Quota, ReadFuture, Source,
};
use uuid::Uuid;

/// Reads live `project_settings` (NULL means unlimited) and ClickHouse
/// evidence. Ingest receives this through its process-scoped evaluator.
pub struct DatabaseSource {
    pub control: Control,
    pub clickhouse: clickhouse::Client,
}

impl Source for DatabaseSource {
    fn settings(&self, project: Uuid) -> ReadFuture<'_, Quota> {
        Box::pin(async move { Ok(Quota::from(&self.control.settings(project).await?)) })
    }

    fn evidence<'a>(
        &'a self,
        ch_project: &'a str,
        range: DayRange,
        candidates: &'a [Contribution],
    ) -> ReadFuture<'a, Evidence> {
        Box::pin(crate::usage::read_evidence(
            &self.clickhouse,
            ch_project,
            range,
            candidates,
        ))
    }
}

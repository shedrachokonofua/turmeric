//! Per-project data-change marker for the query result cache (spec §11).
//!
//! A generation, not a timestamp. Inserting an event older than every event
//! already stored still advances `events`, so a cache keyed on the maximum
//! captured timestamp cannot keep a result that the new row changes. Identity
//! advances only when a mapping row is written: that is the change a
//! dictionary reload later makes visible to a sampled actor predicate.
//! Definitions and settings advance on their own mutations, including a
//! tombstone and a timezone change.
//!
//! Item 132 erases events and identity through [`Control::advance_data_mark`]
//! with [`DataMark::Events`] or [`DataMark::Identity`]. That is the
//! invalidation convention: there is no second one. The advance notifies
//! `turmeric_data_marks` with the project id, and a cache drops that
//! project's entries.

use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::{Control, Error, Result};

/// Channel a data-mark advance notifies. The payload is the project id.
pub const DATA_MARK_CHANNEL: &str = "turmeric_data_marks";

/// Which generation a write moves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataMark {
    /// An event row was stored, or events were erased.
    Events,
    /// A person mapping was stored or erased.
    Identity,
    /// A definition or its lookup rows changed, including a tombstone.
    Definitions,
    /// Project settings changed. Timezone is one of those settings.
    Settings,
}

impl DataMark {
    fn column(self) -> &'static str {
        match self {
            Self::Events => "events",
            Self::Identity => "identity",
            Self::Definitions => "definitions",
            Self::Settings => "settings",
        }
    }
}

/// The four generations of one project. A missing row is zero everywhere.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DataMarks {
    pub events: u64,
    pub identity: u64,
    pub definitions: u64,
    pub settings: u64,
}

impl Control {
    /// The current generations. A project with no row yet is all zeroes, which
    /// is also what a cache records before the first write.
    pub async fn data_marks(&self, project: Uuid) -> Result<DataMarks> {
        let Some(row) = sqlx::query(
            "SELECT events, identity, definitions, settings FROM project_data_marks WHERE project_id = $1",
        )
        .bind(project)
        .fetch_optional(&self.pool)
        .await?
        else {
            return Ok(DataMarks::default());
        };
        marks_from_row(&row)
    }

    /// Advances `mark` by one and notifies listeners. A project that does not
    /// exist is [`Error::NotFound`]. Idempotent only in the sense that a lost
    /// notification still leaves the generation ahead of any cached copy.
    pub async fn advance_data_mark(&self, project: Uuid, mark: DataMark) -> Result<DataMarks> {
        let mut tx = self.pool.begin().await?;
        let marks = advance_mark(&mut tx, project, mark).await?;
        tx.commit().await?;
        Ok(marks)
    }

    /// As [`Control::advance_data_mark`], by the ClickHouse project id. The
    /// writer holds that id and nothing else, so the project resolves inside
    /// the same transaction and the write costs one round trip.
    pub async fn advance_data_mark_by_ch_project(
        &self,
        ch_project_id: &str,
        mark: DataMark,
    ) -> Result<DataMarks> {
        let mut tx = self.pool.begin().await?;
        let marks = advance_mark_by_ch_project(&mut tx, ch_project_id, mark).await?;
        tx.commit().await?;
        Ok(marks)
    }

    /// A listener for [`DATA_MARK_CHANNEL`]. The payload is the project id
    /// whose mark moved. Notifications are lost while the connection is down;
    /// a cache re-reads generations on the next lookup.
    pub async fn data_mark_listener(&self) -> Result<sqlx::postgres::PgListener> {
        let mut listener = sqlx::postgres::PgListener::connect_with(&self.pool).await?;
        listener.listen(DATA_MARK_CHANNEL).await?;
        Ok(listener)
    }
}

/// Advances `mark` inside the caller's transaction and notifies on commit.
pub(crate) async fn advance_mark(
    tx: &mut Transaction<'_, Postgres>,
    project: Uuid,
    mark: DataMark,
) -> Result<DataMarks> {
    let column = mark.column();
    // The column name is one of the four fixed identifiers, never input.
    let row = sqlx::query(&format!(
        "INSERT INTO project_data_marks (project_id, {column})
         SELECT id, 1 FROM projects WHERE id = $1
         ON CONFLICT (project_id) DO UPDATE SET {column} = project_data_marks.{column} + 1
         RETURNING project_id, events, identity, definitions, settings"
    ))
    .bind(project)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(Error::NotFound("project"))?;
    notify_mark(tx, row).await
}

/// As [`advance_mark`], by the ClickHouse project id. `projects.ch_project_id`
/// is text, so this binds text rather than the uuid column's type.
async fn advance_mark_by_ch_project(
    tx: &mut Transaction<'_, Postgres>,
    ch_project_id: &str,
    mark: DataMark,
) -> Result<DataMarks> {
    let column = mark.column();
    let row = sqlx::query(&format!(
        "INSERT INTO project_data_marks (project_id, {column})
         SELECT id, 1 FROM projects WHERE ch_project_id = $1
         ON CONFLICT (project_id) DO UPDATE SET {column} = project_data_marks.{column} + 1
         RETURNING project_id, events, identity, definitions, settings"
    ))
    .bind(ch_project_id)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(Error::NotFound("project"))?;
    notify_mark(tx, row).await
}

/// Notifies the project's cache listeners and returns the new generations.
async fn notify_mark(
    tx: &mut Transaction<'_, Postgres>,
    row: sqlx::postgres::PgRow,
) -> Result<DataMarks> {
    let project: Uuid = sqlx::Row::get(&row, "project_id");
    sqlx::query("SELECT pg_notify($1, $2)")
        .bind(DATA_MARK_CHANNEL)
        .bind(project.to_string())
        .execute(&mut **tx)
        .await?;
    marks_from_row(&row)
}

fn marks_from_row(row: &sqlx::postgres::PgRow) -> Result<DataMarks> {
    Ok(DataMarks {
        events: generation(row, "events")?,
        identity: generation(row, "identity")?,
        definitions: generation(row, "definitions")?,
        settings: generation(row, "settings")?,
    })
}

fn generation(row: &sqlx::postgres::PgRow, column: &str) -> Result<u64> {
    let value: i64 = sqlx::Row::try_get(row, column)?;
    u64::try_from(value).map_err(|_| crate::invalid(format!("data mark {column} is negative")))
}

//! Worker retention snapshots; expired entries never authorize inserts.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use tokio::sync::Mutex;

use crate::{Control, Result};

#[derive(Clone, Copy)]
pub struct Retention {
    pub retention_days: u32,
    pub network_days: u32,
}

pub struct RetentionCache {
    control: Control,
    ttl: Duration,
    entries: Mutex<HashMap<String, (Instant, Option<Retention>)>>,
}

impl RetentionCache {
    pub fn new(control: Control) -> Self {
        Self::with_ttl(control, Duration::from_secs(60))
    }

    pub fn with_ttl(control: Control, ttl: Duration) -> Self {
        Self {
            control,
            ttl,
            entries: Mutex::new(HashMap::new()),
        }
    }
    /// Shared database for cross-worker project identity serialization.
    pub fn pool(&self) -> &sqlx::PgPool {
        self.control.pool()
    }
    /// The control connection, so a writer can advance a project's data mark
    /// on the same pool it uses for the identity lock.
    pub fn control(&self) -> Control {
        self.control.clone()
    }

    pub async fn resolve(&self, project: &str) -> Result<Option<Retention>> {
        // One lock covers the hit check, the expiry sweep and the insert.
        // Misses stay serialized on this map; that is this worker cache, not
        // ingest's project cache.
        let mut entries = self.entries.lock().await;
        if let Some((expires, retention)) = entries.get(project)
            && *expires > Instant::now()
        {
            return Ok(*retention);
        }
        entries.retain(|_, (expires, _)| *expires > Instant::now());
        let retention = match self.control.ingest_project_id(project).await? {
            None => None,
            Some(id) => {
                let settings = self.control.settings(id).await?;
                Some(Retention {
                    retention_days: settings.retention_days,
                    network_days: settings.network_retention_days,
                })
            }
        };
        if entries.len() >= 1024
            && let Some(oldest) = entries
                .iter()
                .min_by_key(|(_, (expires, _))| *expires)
                .map(|(key, _)| key.clone())
        {
            entries.remove(&oldest);
        }
        entries.insert(project.to_owned(), (Instant::now() + self.ttl, retention));
        Ok(retention)
    }
}

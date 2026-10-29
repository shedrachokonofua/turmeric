//! Bounded data-plane snapshots. Cache hits never read Postgres.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::Mutex;
use uuid::Uuid;

use crate::{Control, Result};

pub struct ProjectVerification {
    /// Database project id. Quota admission keys reservations by this id,
    /// never by the token's ClickHouse project string.
    pub id: Uuid,
    pub timezone: String,
    pub origins: Vec<String>,
    pub keys: BTreeMap<String, Vec<u8>>,
}

struct Entry {
    expires: Instant,
    project: Option<Arc<ProjectVerification>>,
}

/// Unknown projects share the TTL and capacity of positive entries. Expired
/// entries are never served, including when the database is unavailable.
pub struct ProjectCache {
    control: Control,
    ttl: Duration,
    entries: Mutex<HashMap<String, Entry>>,
}

impl ProjectCache {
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
    /// The control connection this cache was built with. Ingest uses it as
    /// the process-scoped quota source without opening a second pool.
    pub fn control(&self) -> Control {
        self.control.clone()
    }

    pub async fn resolve(&self, project: &str) -> Result<Option<Arc<ProjectVerification>>> {
        // Serialize misses to bound database concurrency even for attacker-chosen
        // lookup inputs. Neither tokens nor lookup inputs are logged.
        let mut entries = self.entries.lock().await;
        if let Some(entry) = entries.get(project)
            && entry.expires > Instant::now()
        {
            return Ok(entry.project.clone());
        }
        entries.retain(|_, entry| entry.expires > Instant::now());
        let resolved = match self.control.ingest_project_id(project).await? {
            None => None,
            Some(id) => Some(Arc::new(ProjectVerification {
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
            })),
        };
        if entries.len() >= 1024
            && let Some(oldest) = entries
                .iter()
                .min_by_key(|(_, entry)| entry.expires)
                .map(|(key, _)| key.clone())
        {
            entries.remove(&oldest);
        }
        entries.insert(
            project.to_owned(),
            Entry {
                expires: Instant::now() + self.ttl,
                project: resolved.clone(),
            },
        );
        Ok(resolved)
    }
}

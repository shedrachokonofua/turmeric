//! The `TURMERIC_INGEST` stream that ingest publishes into and the workers
//! consume from. Ingest and the worker both call [`ensure_stream`] at startup,
//! so it must be idempotent and safe when several replicas start together.

use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use async_nats::jetstream::{
    self, ErrorCode,
    context::CreateStreamErrorKind,
    stream::{Config, DiscardPolicy, RetentionPolicy, Stream},
};

/// Subjects are `turmeric.ingest.<project_id>.<kind>`. A project id is
/// validated to `[a-z0-9_-]`, so a single `*` matches each segment.
const SUBJECTS: &str = "turmeric.ingest.*.*";

/// Server error code for a stream name already created with another config.
/// It is the race signal: another replica created the stream between our
/// lookup and our create, so the lookup must run again.
const STREAM_NAME_EXIST: ErrorCode = ErrorCode(10058);

/// Bounds the lookup-create-update loop. Each pass only repeats after a
/// concurrent create, so a second pass almost always succeeds; a persistent
/// error must surface rather than spin.
const MAX_ATTEMPTS: usize = 5;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamSettings {
    pub replicas: usize,
    pub duplicate_window: Duration,
    pub max_age: Duration,
    /// Byte limit of each stream copy. At the limit the server removes the
    /// oldest messages and keeps accepting new ones. It reserves this many
    /// bytes times `replicas` against the account's storage quota.
    pub max_bytes: i64,
}

/// Creates the `TURMERIC_INGEST` stream, or converges an existing one onto
/// `settings`, and returns it. Safe under concurrent callers: a create that
/// loses a race to another replica retries against the stream that replica made.
pub async fn ensure_stream(js: &jetstream::Context, settings: &StreamSettings) -> Result<Stream> {
    let config = stream_config(settings);
    for _ in 0..MAX_ATTEMPTS {
        let stream = match js.get_or_create_stream(config.clone()).await {
            Ok(stream) => stream,
            Err(err) if is_name_exists(&err.kind()) => continue,
            Err(err) => {
                return Err(err).with_context(|| format!("creating stream {}", config.name));
            }
        };
        match js.update_stream(&config).await {
            Ok(_) => return Ok(stream),
            Err(err) if is_name_exists(&err.kind()) => continue,
            Err(err) => {
                return Err(err).with_context(|| format!("updating stream {}", config.name));
            }
        }
    }
    bail!(
        "stream {} kept changing between lookup and create; giving up",
        config.name
    )
}

fn stream_config(settings: &StreamSettings) -> Config {
    Config {
        name: turmeric_protocol::STREAM_NAME.to_owned(),
        subjects: vec![SUBJECTS.to_owned()],
        retention: RetentionPolicy::Limits,
        max_age: settings.max_age,
        max_bytes: settings.max_bytes,
        discard: DiscardPolicy::Old,
        duplicate_window: settings.duplicate_window,
        num_replicas: settings.replicas,
        ..Default::default()
    }
}

fn is_name_exists(kind: &CreateStreamErrorKind) -> bool {
    matches!(kind, CreateStreamErrorKind::JetStream(err) if err.kind() == STREAM_NAME_EXIST)
}

#[cfg(test)]
mod tests {
    use turmeric_protocol::{SubjectKind, ingest_subject};

    use super::*;

    fn settings() -> StreamSettings {
        StreamSettings {
            replicas: 3,
            duplicate_window: Duration::from_secs(86_400),
            max_age: Duration::from_secs(259_200),
            max_bytes: 3_221_225_472,
        }
    }

    #[test]
    fn stream_config_matches_the_spec_settings() {
        let config = stream_config(&settings());
        assert_eq!(config.name, "TURMERIC_INGEST");
        assert_eq!(config.subjects, ["turmeric.ingest.*.*"]);
        assert_eq!(config.num_replicas, 3);
        assert_eq!(config.duplicate_window, Duration::from_secs(86_400));
        assert_eq!(config.max_age, Duration::from_secs(259_200));
        assert_eq!(config.retention, RetentionPolicy::Limits);
        assert_eq!(config.max_bytes, 3_221_225_472);
        assert_eq!(config.discard, DiscardPolicy::Old);
    }

    #[test]
    fn stream_subject_matches_each_published_subject_segment_for_segment() {
        let pattern = &stream_config(&settings()).subjects[0];
        let pattern_parts: Vec<_> = pattern.split('.').collect();
        for kind in [
            SubjectKind::Events,
            SubjectKind::Network,
            SubjectKind::Errors,
            SubjectKind::Vitals,
            SubjectKind::ReplayIndex,
            SubjectKind::Warnings,
        ] {
            let published = ingest_subject("dev", kind);
            let published_parts: Vec<_> = published.split('.').collect();
            assert_eq!(pattern_parts.len(), published_parts.len());
            assert!(
                pattern_parts
                    .iter()
                    .zip(&published_parts)
                    .all(|(p, s)| *p == "*" || p == s),
                "{published} must match {pattern}"
            );
        }
    }
}

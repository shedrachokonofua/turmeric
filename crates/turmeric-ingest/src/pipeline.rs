//! The ordered acceptance rules for one SDK batch, with no HTTP in them.
//! The handler reads the request, calls [`accept`], publishes the result and
//! maps a [`Rejection`] to a status. Keeping the order here means each rule
//! is tested without a server.
//!
//! Order: origin allowlist (403), token verify with the origin bound (401),
//! gunzip under the decompressed cap (413), JSON depth (413), typed parse
//! (400), event count (413), session binding (403), then normalization.

use anyhow::Context;
use std::io::Read;

use chrono::{DateTime, Utc};
use flate2::read::GzDecoder;
use turmeric_protocol::SubjectKind;
use turmeric_protocol::wire::Batch;
use turmeric_token::{Claims, TokenError};

use crate::normalize::{self, RequestFacts};

/// The caps every batch is checked against. Built once from `Config` at
/// startup, so `accept` never reads deployment state.
#[derive(Debug, Clone)]
pub struct Limits {
    pub max_raw_bytes: usize,
    pub max_decompressed_bytes: usize,
    pub max_events_per_batch: usize,
    pub max_json_depth: usize,
}

/// One project's database identity: the `ch_project_id` tokens carry and the
/// origins its edge serves. Resolved per request from the control plane; no
/// deployment config supplies it.
#[derive(Debug, Clone)]
pub struct ProjectIdentity {
    pub project_id: String,
    pub allowed_origins: Vec<String>,
}

/// Why a batch was refused. The variant decides the HTTP status and the body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rejection {
    OriginNotAllowed,
    Token(TokenError),
    TokenProjectMismatch,
    /// The body is over the raw or decompressed cap.
    BodyTooLarge,
    /// The normalized batch is larger than NATS will accept as one message.
    PayloadTooLarge,
    /// The gzip stream does not decode.
    BadGzip,
    TooDeep,
    Malformed,
    TooManyEvents,
    /// An event's `session_id` differs from the token's session claim.
    SessionMismatch,
}

impl Rejection {
    pub fn status(&self) -> u16 {
        match self {
            Self::OriginNotAllowed | Self::TokenProjectMismatch | Self::SessionMismatch => 403,
            Self::Token(_) => 401,
            Self::BodyTooLarge | Self::PayloadTooLarge | Self::TooDeep | Self::TooManyEvents => 413,
            Self::BadGzip | Self::Malformed => 400,
        }
    }

    /// The snake_case error key the SDK and logs see. A 4xx that is not in this
    /// list is dropped by the SDK, so keys must stay stable.
    pub fn error_key(&self) -> &'static str {
        match self {
            Self::OriginNotAllowed => "origin_not_allowed",
            Self::Token(TokenError::Malformed) => "malformed",
            Self::Token(TokenError::UnknownKid) => "unknown_kid",
            Self::Token(TokenError::BadSignature) => "bad_signature",
            Self::Token(TokenError::Expired) => "expired",
            Self::Token(TokenError::NotYetValid) => "not_yet_valid",
            Self::Token(TokenError::OriginMismatch) => "origin_mismatch",
            Self::TokenProjectMismatch => "project_mismatch",
            Self::BodyTooLarge => "body_too_large",
            Self::PayloadTooLarge => "payload_too_large",
            Self::BadGzip => "bad_gzip",
            Self::TooDeep => "json_too_deep",
            Self::Malformed => "malformed_batch",
            Self::TooManyEvents => "too_many_events",
            Self::SessionMismatch => "session_mismatch",
        }
    }
}

/// Maps a token `kid` to its signing key. `None` means the kid is unknown.
pub type KeyLookup = dyn Fn(&str) -> Option<Vec<u8>> + Send + Sync;

/// One request as the handler read it. `body` is the bytes as received,
/// gzipped when `gzipped`.
#[derive(Debug, Clone, Copy)]
pub struct Request<'a> {
    pub token: &'a str,
    pub origin: &'a str,
    pub body: &'a [u8],
    pub gzipped: bool,
    pub facts: RequestFacts<'a>,
    pub received_at: DateTime<Utc>,
}

/// Runs the acceptance rules for one request against the verifying keys.
/// Every channel is capped and session-bound the same way events are.
pub fn accept(
    limits: &Limits,
    project: &ProjectIdentity,
    keys: &KeyLookup,
    request: Request<'_>,
) -> Result<normalize::Channels, Rejection> {
    let validated = validate(limits, project, keys, request)?;
    validated.normalize(request.facts, request.received_at)
}

/// Authenticated, capped and session-bound input, before clock normalization.
#[derive(Clone)]
pub struct Validated {
    pub(crate) batch: Batch,
    pub(crate) claims: Claims,
}

impl Validated {
    /// Project authenticated input before normalization/redaction. Network
    /// headers and metadata remain; console excludes other error kinds.
    pub(crate) fn project(&self, bodies: bool, console: bool) -> Self {
        let mut input = self.clone();
        if !bodies {
            for record in &mut input.batch.network {
                record.request_body = None;
                record.response_body = None;
            }
        }
        if !console {
            input
                .batch
                .errors
                .retain(|record| record.kind != turmeric_protocol::wire::ErrorKind::Console);
        }
        input
    }

    pub fn normalize(
        self,
        facts: RequestFacts<'_>,
        received_at: DateTime<Utc>,
    ) -> Result<normalize::Channels, Rejection> {
        normalize_checked(self.batch, &self.claims, facts, received_at)
    }

    /// Re-normalizes a matching retry without the first-delivery age horizon;
    /// the adapter applies the retained decision and timestamps.
    pub(crate) fn normalize_retained(
        self,
        facts: RequestFacts<'_>,
        received_at: DateTime<Utc>,
    ) -> Result<normalize::Channels, Rejection> {
        normalize::normalize_retained_batch(self.batch, &self.claims, facts, received_at)
            .map_err(|_| Rejection::Malformed)
    }
}

/// Applies the origin allowlist, verifies the token bound to that origin and
/// checks the claimed project. The batch and replay endpoints share this order.
pub fn authenticate(
    project: &ProjectIdentity,
    keys: &KeyLookup,
    token: &str,
    origin: &str,
    now_unix: i64,
) -> Result<Claims, Rejection> {
    if !project
        .allowed_origins
        .iter()
        .any(|allowed| allowed == origin)
    {
        return Err(Rejection::OriginNotAllowed);
    }
    let claims =
        turmeric_token::verify(token, keys, now_unix, Some(origin)).map_err(Rejection::Token)?;
    if claims.project != project.project_id {
        return Err(Rejection::TokenProjectMismatch);
    }
    Ok(claims)
}

/// Performs every pre-normalization check in the same order as [`accept`].
pub fn validate(
    limits: &Limits,
    project: &ProjectIdentity,
    keys: &KeyLookup,
    request: Request<'_>,
) -> Result<Validated, Rejection> {
    let Request {
        token,
        origin,
        body,
        gzipped,
        facts: _,
        received_at,
    } = request;
    let now_unix = received_at.timestamp();
    if body.len() > limits.max_raw_bytes {
        return Err(Rejection::BodyTooLarge);
    }
    let claims = authenticate(project, keys, token, origin, now_unix)?;
    let json = if gzipped {
        gunzip_capped(body, limits.max_decompressed_bytes)?
    } else {
        body.to_vec()
    };
    if json_depth_exceeds(&json, limits.max_json_depth) {
        return Err(Rejection::TooDeep);
    }
    let batch: Batch = serde_json::from_slice(&json).map_err(|_| Rejection::Malformed)?;
    if batch.events.len() > limits.max_events_per_batch
        || batch.network.len() > limits.max_events_per_batch
        || batch.errors.len() > limits.max_events_per_batch
        || batch.vitals.len() > limits.max_events_per_batch
    {
        return Err(Rejection::TooManyEvents);
    }
    if channel_session_mismatch(&batch, &claims.session_id) {
        return Err(Rejection::SessionMismatch);
    }
    Ok(Validated { batch, claims })
}

fn channel_session_mismatch(batch: &Batch, session_id: &str) -> bool {
    batch
        .events
        .iter()
        .any(|event| event.session_id != session_id)
        || batch
            .network
            .iter()
            .any(|record| record.session_id != session_id)
        || batch
            .errors
            .iter()
            .any(|record| record.session_id != session_id)
        || batch
            .vitals
            .iter()
            .any(|record| record.session_id != session_id)
}

/// One channel ready to publish. `msg_id` is
/// `<project_id>:<batch_id>:<channel>:v2`: the stream is shared across
/// projects, so scoping the id by project keeps one project's batch from
/// deduplicating another's, while a retry of the same batch still dedupes per
/// channel. The trailing namespace marker keeps the scoped ids disjoint from
/// every pre-scoping `<batch spelling>:<channel>` id, which always ends in a
/// channel name and can therefore never end in `v2`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outbound {
    pub kind: SubjectKind,
    pub msg_id: String,
    pub payload: Vec<u8>,
}

/// Trailing marker of the project-scoped message id. A pre-scoping id is
/// `<batch spelling>:<channel>` and always ends in one of the four channel
/// names, so it can never end in this marker.
const SCOPED_SUFFIX: &str = "v2";

/// Serializes each non-empty channel. An empty channel is not published. A
/// channel whose JSON exceeds `max_payload` under its scoped id is refused
/// only when no pre-scoping spellings are supplied: with a spelling list the
/// caller must probe whether the channel already landed under the shorter old
/// id before it decides, because the current serialization can have grown
/// past the legacy header while the stored copy still exists.
pub fn outbound(
    channels: &normalize::Channels,
    max_payload: usize,
    legacy_spellings: &[String],
) -> Result<Vec<Outbound>, Rejection> {
    let ids = Ids {
        project: channels.events.project_id.as_str(),
        batch: channels.events.batch_id.as_str(),
    };
    let mut messages = Vec::new();
    push(
        &mut messages,
        &ids,
        SubjectKind::Events,
        &channels.events,
        channels.events.events.len(),
        max_payload,
        legacy_spellings,
    )?;
    push(
        &mut messages,
        &ids,
        SubjectKind::Network,
        &channels.network,
        channels.network.records.len(),
        max_payload,
        legacy_spellings,
    )?;
    push(
        &mut messages,
        &ids,
        SubjectKind::Errors,
        &channels.errors,
        channels.errors.records.len(),
        max_payload,
        legacy_spellings,
    )?;
    push(
        &mut messages,
        &ids,
        SubjectKind::Vitals,
        &channels.vitals,
        channels.vitals.records.len(),
        max_payload,
        legacy_spellings,
    )?;
    Ok(messages)
}

/// The parts of one channel's message id: the project scope and the canonical
/// batch UUID.
struct Ids<'a> {
    project: &'a str,
    batch: &'a str,
}

fn push<T: serde::Serialize>(
    messages: &mut Vec<Outbound>,
    ids: &Ids<'_>,
    kind: SubjectKind,
    value: &T,
    records: usize,
    max_payload: usize,
    legacy_spellings: &[String],
) -> Result<(), Rejection> {
    if records == 0 {
        return Ok(());
    }
    let payload = serde_json::to_vec(value).map_err(|_| Rejection::Malformed)?;
    let msg_id = format!(
        "{}:{}:{}:{SCOPED_SUFFIX}",
        ids.project,
        ids.batch,
        kind.as_str()
    );
    // An empty spelling list is a caller that will publish this channel now,
    // so an oversize one is refused here. A caller that still has spellings to
    // probe, or that looks the scoped id up itself, serializes the channel and
    // decides after the lookup: refusing here would drop a stored copy.
    if check_publishable(payload.len(), &msg_id, max_payload).is_err()
        && legacy_spellings.is_empty()
    {
        return Err(Rejection::PayloadTooLarge);
    }
    messages.push(Outbound {
        kind,
        msg_id,
        payload,
    });
    Ok(())
}

/// Normalization as a rejection, so every caller surfaces the same
/// snake_case error key (`malformed_batch`) the HTTP surface answers with.
pub(crate) fn normalize_checked(
    batch: Batch,
    claims: &Claims,
    facts: RequestFacts<'_>,
    received_at: DateTime<Utc>,
) -> Result<normalize::Channels, Rejection> {
    normalize::normalize_batch(batch, claims, facts, received_at).map_err(|_| Rejection::Malformed)
}

/// Publishes one channel and waits for its PubAck.
///
/// A channel stored before message ids were project-scoped carries the
/// pre-scoping `<batch spelling>:<channel>` id, and the SDK's durable outbox
/// retries it after a deploy. JetStream dedupes only an identical id, so a
/// retry must find out whether that id already holds the channel.
///
/// `legacy` is the stream and the spellings to look up, or `None` to skip the
/// lookup. The spellings are bounded by the admission and request forms; a
/// hit on any of them means the channel is already stored and its scoped id is
/// claimed by a marker, so every later publish of that scoped id is a
/// duplicate, whatever spelling or process retries it.
pub async fn publish_channel(
    js: &async_nats::jetstream::Context,
    subject: String,
    project_id: &str,
    message: &Outbound,
    legacy: Option<(&async_nats::jetstream::stream::Stream, &[String])>,
    max_payload: usize,
) -> anyhow::Result<()> {
    if let Some((stream, spellings)) = legacy {
        let ids: Vec<String> = spellings
            .iter()
            .map(|spelling| legacy_msg_id(spelling, message.kind))
            .collect();
        if probe_legacy(js, stream, project_id, &subject, &ids).await? {
            publish_marker(js, project_id, &message.msg_id).await?;
            return Ok(());
        }
    }
    publish_scoped(js, subject, message, max_payload).await
}

/// Payload of the dedupe probe. No consumer filters its subject, so the bytes
/// are never parsed.
const PROBE_PAYLOAD: &[u8] = b"pre-scoping message id probe";

/// Whether the channel is already stored under its pre-scoping id.
///
/// A marker published with the old id on a subject no consumer filters is
/// stored only when no message in the duplicate window holds that id. A
/// duplicate ack names the message that holds it by sequence: this channel's
/// subject plus the old id means it landed, and nothing is published. Either
/// way the id is spent for the rest of the window, so no second copy can be
/// stored under it.
///
/// The publish is the whole lookup. There is no prior read of the subject: a
/// last-message read returns the stored payload, which a client can make as
/// large as `max_payload`, so every accepted channel would pull that much
/// from NATS. The named message is the marker in the common case; it is a
/// pre-deploy channel only when that channel was stored under the old id.
///
/// Unlike the scoped lookup, this one has to claim: the old id must be spent
/// for the rest of the window so no second copy can be stored under it, and
/// only the marker publish does that. A pre-scoping id is never published
/// again by this process, so the claim costs nothing.
pub(crate) async fn legacy_landed(
    js: &async_nats::jetstream::Context,
    stream: &async_nats::jetstream::stream::Stream,
    project_id: &str,
    subject: &str,
    legacy_id: &str,
) -> anyhow::Result<bool> {
    let (duplicate, sequence) = publish_marker(js, project_id, legacy_id).await?;
    if !duplicate {
        return Ok(false);
    }
    stored_on_subject(stream, sequence, subject, legacy_id).await
}

/// Whether the scoped id already holds this channel's message.
///
/// The lookup must not claim the id: a retry that cannot fit its channel must
/// leave the id to a delivery that can, and a claim would turn that delivery's
/// publish into a duplicate, losing the channel. It must not publish at all:
/// a conditional offer with `Nats-Expected-Last-Msg-Id` is answered
/// `WrongLastMessageId` and stores nothing on a single-server stream, but on a
/// replicated one the rejected id is left "in process" and the later data
/// publish fails `duplicate message id is in process` (nats-server 2.11.17,
/// three replicas), which is the same lost channel. So the lookup only reads:
/// the last message on the channel's subject, which is where a grown retry's
/// channel sits unless a newer batch published after it. That read proves the
/// channel stored; anything else leaves it unproven, and the caller refuses
/// the channel as a 413. An unproven read is a retryable error, never a
/// refusal: the channel may be stored.
pub(crate) async fn scoped_landed(
    stream: &async_nats::jetstream::stream::Stream,
    subject: &str,
    scoped_id: &str,
) -> anyhow::Result<bool> {
    match stream.get_last_raw_message_by_subject(subject).await {
        Ok(stored) => Ok(carries(&stored, scoped_id)),
        // Nothing is stored on the subject, so nothing holds the id.
        Err(error)
            if error.kind()
                == async_nats::jetstream::stream::RawMessageErrorKind::NoMessageFound =>
        {
            Ok(false)
        }
        // An unproven answer must not refuse a channel that may be stored.
        Err(error) => Err(error).context("reading the last message of the channel"),
    }
}

async fn stored_on_subject(
    stream: &async_nats::jetstream::stream::Stream,
    sequence: u64,
    subject: &str,
    id: &str,
) -> anyhow::Result<bool> {
    match stream.get_raw_message(sequence).await {
        Ok(stored) => Ok(stored.subject.as_str() == subject && carries(&stored, id)),
        // The message that held the id is gone, so the channel is not stored
        // under it. Age removes a message, and so does the stream's byte limit,
        // which can leave the window entry live: see the dedupe risk under
        // "NATS JetStream" in docs/spec.md.
        Err(error)
            if error.kind()
                == async_nats::jetstream::stream::RawMessageErrorKind::NoMessageFound =>
        {
            Ok(false)
        }
        // An unproven answer must not publish a second copy: the retry is a 503.
        Err(error) => Err(error).context("reading the message named by the dedupe probe"),
    }
}

/// Looks a channel up under every pre-scoping id at once.
///
/// The markers of one channel are published together, so the lookup costs one
/// acknowledgement round trip however many spellings it covers: ingest latency
/// is bound by durable publishes, and a serial marker per spelling made one
/// request pay six acks instead of two (see the runtime budget). One landing
/// spelling proves the channel stored; only when none does is an error
/// returned, so an unproven sibling cannot fail a channel already found.
pub(crate) async fn probe_legacy(
    js: &async_nats::jetstream::Context,
    stream: &async_nats::jetstream::stream::Stream,
    project_id: &str,
    subject: &str,
    legacy_ids: &[String],
) -> anyhow::Result<bool> {
    let probes = legacy_ids
        .iter()
        .map(|legacy_id| legacy_landed(js, stream, project_id, subject, legacy_id));
    let mut failure = None;
    for result in futures_util::future::join_all(probes).await {
        match result {
            Ok(true) => return Ok(true),
            Ok(false) => {}
            Err(error) => failure = failure.or(Some(error)),
        }
    }
    match failure {
        Some(error) => Err(error),
        None => Ok(false),
    }
}

fn carries(stored: &async_nats::jetstream::message::StreamMessage, legacy_id: &str) -> bool {
    stored
        .headers
        .get(async_nats::header::NATS_MESSAGE_ID)
        .is_some_and(|value| value.as_str() == legacy_id)
}

/// Publishes a marker that claims `id` in the stream's dedupe window. Returns
/// whether the window already held `id` and the sequence that holds it. The
/// migration subject has no consumer, so the marker is never parsed.
pub(crate) async fn publish_marker(
    js: &async_nats::jetstream::Context,
    project_id: &str,
    id: &str,
) -> anyhow::Result<(bool, u64)> {
    let mut headers = async_nats::HeaderMap::new();
    headers.insert(async_nats::header::NATS_MESSAGE_ID, id);
    let subject = format!("turmeric.ingest.{project_id}.migration");
    let ack = js
        .publish_with_headers(subject, headers, PROBE_PAYLOAD.into())
        .await?
        .await?;
    Ok((ack.duplicate, ack.sequence))
}

/// The pre-scoping message id of one channel, in the spelling the probe uses.
pub(crate) fn legacy_msg_id(spelling: &str, kind: SubjectKind) -> String {
    format!("{spelling}:{}", kind.as_str())
}

/// Checks the scoped header after the legacy probe had its chance: a channel
/// that landed under the shorter old id is skipped above, and only a channel
/// that must be published now is refused as a 413. A caller that ran one probe
/// wave for several channels calls this directly.
///
/// A duplicate ack is success only when the message that holds the id is this
/// channel's, on this subject: the id names the channel's own data, so a
/// concurrent delivery that stored it first is a legitimate dedupe. A marker
/// claim under the same id is not, and it fails as a retryable error instead
/// of acknowledging a channel that was never stored.
pub(crate) async fn publish_scoped(
    js: &async_nats::jetstream::Context,
    subject: String,
    message: &Outbound,
    max_payload: usize,
) -> anyhow::Result<()> {
    use tracing::Instrument as _;

    check_publishable(message.payload.len(), &message.msg_id, max_payload)
        .map_err(|error| anyhow::anyhow!("{}", error.error_key()))?;
    let producer = turmeric_telemetry::nats::producer_span(message.kind.as_str());
    async move {
        let mut headers = async_nats::HeaderMap::new();
        headers.insert(async_nats::header::NATS_MESSAGE_ID, message.msg_id.as_str());
        let remaining = max_payload
            .saturating_sub(message.payload.len())
            .saturating_sub(msg_id_overhead(&message.msg_id));
        turmeric_telemetry::nats::inject_headers_bounded(&mut headers, remaining);
        let ack = match js
            .publish_with_headers(subject.clone(), headers, message.payload.clone().into())
            .await
        {
            Ok(ack_fut) => match ack_fut.await {
                Ok(ack) => ack,
                Err(error) => {
                    tracing::Span::current().record("otel.status_code", "ERROR");
                    return Err(error.into());
                }
            },
            Err(error) => {
                tracing::Span::current().record("otel.status_code", "ERROR");
                return Err(error.into());
            }
        };
        if ack.duplicate {
            // A duplicate ack means some message already holds the id, and this
            // publish stored nothing. It is this channel only when that message
            // sits on this subject with this id: a marker claiming the id on the
            // migration subject proves the data landed elsewhere or not at all,
            // and reporting success here would answer 200 with no channel data.
            let stream = js
                .get_stream(turmeric_protocol::STREAM_NAME)
                .await
                .context("reading the stream for a duplicate publish")?;
            anyhow::ensure!(
                stored_on_subject(&stream, ack.sequence, &subject, &message.msg_id).await?,
                "duplicate message id does not name this channel"
            );
        }
        Ok(())
    }
    .instrument(producer)
    .await
}

/// Bytes the `Nats-Msg-Id` header adds to the published message: the
/// `NATS/1.0` preamble, the trailing blank line and the one header entry.
/// async-nats refuses a publish whose header block plus payload exceeds the
/// server's `max_payload`, so the fit check adds them.
fn msg_id_overhead(msg_id: &str) -> usize {
    const FRAMING: &str = "NATS/1.0\r\n\r\nNats-Msg-Id: \r\n";
    FRAMING.len() + msg_id.len()
}

/// Checks the serialized batch against the largest message NATS accepts. A
/// batch that passes every other cap can still exceed NATS's `max_payload`
/// (1 MiB by default, below the 4 MiB decompressed cap), and the published
/// message carries the scoped id's header besides the payload. Publishing it
/// would fail every retry, so it is refused here as a 413 the SDK drops,
/// instead of surfacing as the 503 that tells it to retry.
pub fn check_publishable(
    payload_len: usize,
    msg_id: &str,
    max_payload: usize,
) -> Result<(), Rejection> {
    if payload_len.saturating_add(msg_id_overhead(msg_id)) > max_payload {
        return Err(Rejection::PayloadTooLarge);
    }
    Ok(())
}

/// Inflates `body` and refuses output past `cap`. The read is bounded, so a
/// gzip bomb is never fully materialized.
pub fn gunzip_capped(body: &[u8], cap: usize) -> Result<Vec<u8>, Rejection> {
    let mut out = Vec::new();
    let limit = u64::try_from(cap).unwrap_or(u64::MAX).saturating_add(1);
    GzDecoder::new(body)
        .take(limit)
        .read_to_end(&mut out)
        .map_err(|_| Rejection::BadGzip)?;
    if out.len() > cap {
        return Err(Rejection::BodyTooLarge);
    }
    Ok(out)
}

/// Reports whether the JSON nests deeper than `max`. It scans bytes, tracking
/// string literals and escapes, so brackets inside a string do not count.
/// Running before the typed parse keeps a deeply nested payload from driving
/// serde's recursion.
pub fn json_depth_exceeds(json: &[u8], max: usize) -> bool {
    let mut depth = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    for &byte in json {
        if in_string {
            match (escaped, byte) {
                (true, _) => escaped = false,
                (false, b'\\') => escaped = true,
                (false, b'"') => in_string = false,
                _ => {}
            }
            continue;
        }
        match byte {
            b'"' => in_string = true,
            b'[' | b'{' => {
                depth += 1;
                if depth > max {
                    return true;
                }
            }
            b']' | b'}' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use std::io::Write;
    use turmeric_protocol::ingested::IngestedBatch;

    const ORIGIN: &str = "http://127.0.0.1:4173";
    const BATCH_ID: &str = "6f1c3a9e-2b7d-4c1a-8e5f-0d9a7b3c2e14";
    const KEY: &[u8] = &[7u8; 32];
    const NOW: i64 = 1_792_454_400;

    fn limits() -> Limits {
        Limits {
            max_raw_bytes: 524_288,
            max_decompressed_bytes: 4_194_304,
            max_events_per_batch: 500,
            max_json_depth: 32,
        }
    }

    fn keys(kid: &str) -> Option<Vec<u8>> {
        (kid == "k1").then(|| KEY.to_vec())
    }

    fn token(origin: &str, project: &str) -> String {
        turmeric_token::mint(
            &Claims {
                kid: "k1".into(),
                project: project.into(),
                origin: origin.into(),
                session_id: "s1".into(),
                user: None,
                iat: NOW - 10,
                exp: NOW + 3600,
            },
            KEY,
        )
    }

    fn received() -> DateTime<Utc> {
        Utc.timestamp_opt(NOW, 0).unwrap()
    }

    fn batch_json(events: usize) -> Vec<u8> {
        batch_with_sessions(&vec!["s1"; events])
    }

    /// One event per entry, each carrying that entry as its `session_id`.
    fn batch_with_sessions(sessions: &[&str]) -> Vec<u8> {
        let events: Vec<_> = sessions
            .iter()
            .map(|session| {
                serde_json::json!({
                    "uuid": "0f0d4a7e-6b1a-4e0e-9a55-2a5c8b1d9e11",
                    "event": "click",
                    "ts": "2026-10-20T11:59:59.000Z",
                    "distinct_id": "anon",
                    "session_id": session,
                    "properties": {},
                })
            })
            .collect();
        serde_json::to_vec(&serde_json::json!({
            "batch_id": BATCH_ID,
            "sent_at": "2026-10-20T12:00:00.000Z",
            "attempt": 1,
            "sdk": {"name": "turmeric-js", "version": "0.1.0"},
            "events": events,
        }))
        .unwrap()
    }

    fn gzip(bytes: &[u8]) -> Vec<u8> {
        let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        enc.write_all(bytes).unwrap();
        enc.finish().unwrap()
    }

    fn run(
        origin: &str,
        token_text: &str,
        body: &[u8],
        gzipped: bool,
        limits: &Limits,
    ) -> Result<IngestedBatch, Rejection> {
        run_channels(origin, token_text, body, gzipped, limits).map(|channels| channels.events)
    }

    fn run_channels(
        origin: &str,
        token_text: &str,
        body: &[u8],
        gzipped: bool,
        limits: &Limits,
    ) -> Result<normalize::Channels, Rejection> {
        accept(
            limits,
            &ProjectIdentity {
                project_id: "dev".into(),
                allowed_origins: vec![ORIGIN.into(), "http://localhost:4173".into()],
            },
            &keys,
            Request {
                token: token_text,
                origin,
                body,
                gzipped,
                facts: RequestFacts::default(),
                received_at: received(),
            },
        )
    }

    #[test]
    fn a_valid_batch_is_accepted() {
        let body = batch_json(1);
        let out = run(ORIGIN, &token(ORIGIN, "dev"), &body, false, &limits());
        assert_eq!(out.map(|b| b.events.len()), Ok(1));
    }

    #[test]
    fn an_origin_outside_the_allowlist_is_403_before_the_token_is_read() {
        let body = batch_json(1);
        let err = run("https://evil.test", "not-a-token", &body, false, &limits());
        assert_eq!(err, Err(Rejection::OriginNotAllowed));
        assert_eq!(Rejection::OriginNotAllowed.status(), 403);
    }

    #[test]
    fn a_token_minted_for_another_origin_is_401_origin_mismatch() {
        let body = batch_json(1);
        let other = "http://localhost:4173";
        let err = run(other, &token(ORIGIN, "dev"), &body, false, &limits());
        assert_eq!(err, Err(Rejection::Token(TokenError::OriginMismatch)));
        assert_eq!(Rejection::Token(TokenError::OriginMismatch).status(), 401);
        assert_eq!(
            Rejection::Token(TokenError::OriginMismatch).error_key(),
            "origin_mismatch"
        );
    }

    #[test]
    fn a_token_for_another_project_is_403() {
        let body = batch_json(1);
        let err = run(ORIGIN, &token(ORIGIN, "other"), &body, false, &limits());
        assert_eq!(err, Err(Rejection::TokenProjectMismatch));
        assert_eq!(Rejection::TokenProjectMismatch.status(), 403);
    }

    #[test]
    fn an_expired_token_is_401_expired() {
        let expired = turmeric_token::mint(
            &Claims {
                kid: "k1".into(),
                project: "dev".into(),
                origin: ORIGIN.into(),
                session_id: "s1".into(),
                user: None,
                iat: NOW - 7200,
                exp: NOW - 3600,
            },
            KEY,
        );
        let err = run(ORIGIN, &expired, &batch_json(1), false, &limits());
        assert_eq!(err, Err(Rejection::Token(TokenError::Expired)));
        assert_eq!(Rejection::Token(TokenError::Expired).error_key(), "expired");
    }

    #[test]
    fn a_token_signed_with_an_unknown_kid_is_401_unknown_kid() {
        let unknown = turmeric_token::mint(
            &Claims {
                kid: "k9".into(),
                project: "dev".into(),
                origin: ORIGIN.into(),
                session_id: "s1".into(),
                user: None,
                iat: NOW - 10,
                exp: NOW + 3600,
            },
            KEY,
        );
        let err = run(ORIGIN, &unknown, &batch_json(1), false, &limits());
        assert_eq!(err, Err(Rejection::Token(TokenError::UnknownKid)));
        assert_eq!(
            Rejection::Token(TokenError::UnknownKid).error_key(),
            "unknown_kid"
        );
    }

    #[test]
    fn a_raw_body_over_the_cap_is_413_before_any_parse() {
        let mut small = limits();
        small.max_raw_bytes = 10;
        let err = run(ORIGIN, &token(ORIGIN, "dev"), &batch_json(1), false, &small);
        assert_eq!(err, Err(Rejection::BodyTooLarge));
        assert_eq!(Rejection::BodyTooLarge.status(), 413);
    }

    #[test]
    fn a_gzip_bomb_is_capped_at_the_decompressed_limit() {
        let mut tight = limits();
        tight.max_decompressed_bytes = 1_000;
        let big = batch_json(50);
        let err = run(ORIGIN, &token(ORIGIN, "dev"), &gzip(&big), true, &tight);
        assert_eq!(err, Err(Rejection::BodyTooLarge));
    }

    #[test]
    fn a_body_that_is_not_gzip_is_400_bad_gzip() {
        let err = run(
            ORIGIN,
            &token(ORIGIN, "dev"),
            b"plain text",
            true,
            &limits(),
        );
        assert_eq!(err, Err(Rejection::BadGzip));
        assert_eq!(Rejection::BadGzip.status(), 400);
    }

    #[test]
    fn json_nested_past_the_cap_is_413_before_the_typed_parse() {
        let deep = format!("{}1{}", "[".repeat(40), "]".repeat(40));
        let err = run(
            ORIGIN,
            &token(ORIGIN, "dev"),
            deep.as_bytes(),
            false,
            &limits(),
        );
        assert_eq!(err, Err(Rejection::TooDeep));
    }

    #[test]
    fn brackets_inside_a_string_do_not_count_toward_depth() {
        let text = format!(r#"{{"s": "{}"}}"#, "[".repeat(100));
        assert!(!json_depth_exceeds(text.as_bytes(), 4));
    }

    #[test]
    fn an_escaped_quote_does_not_end_a_string_early() {
        let text = r#"{"s": "a\"[[[[[[[[[[[[\"x"}"#;
        assert!(!json_depth_exceeds(text.as_bytes(), 2));
    }

    #[test]
    fn depth_exactly_at_the_cap_is_allowed() {
        let text = format!("{}1{}", "[".repeat(32), "]".repeat(32));
        assert!(!json_depth_exceeds(text.as_bytes(), 32));
        let over = format!("{}1{}", "[".repeat(33), "]".repeat(33));
        assert!(json_depth_exceeds(over.as_bytes(), 32));
    }

    #[test]
    fn a_session_bound_batch_whose_events_all_match_the_token_is_accepted() {
        let body = batch_with_sessions(&["s1", "s1"]);
        let out = run(ORIGIN, &token(ORIGIN, "dev"), &body, false, &limits());
        assert_eq!(out.map(|b| b.events.len()), Ok(2));
    }

    #[test]
    fn one_event_on_another_session_rejects_the_whole_batch_as_session_mismatch() {
        let body = batch_with_sessions(&["s1", "s1", "s2"]);
        let err = run(ORIGIN, &token(ORIGIN, "dev"), &body, false, &limits());
        assert_eq!(err, Err(Rejection::SessionMismatch));
        assert_eq!(Rejection::SessionMismatch.status(), 403);
        assert_eq!(Rejection::SessionMismatch.error_key(), "session_mismatch");
    }

    #[test]
    fn an_origin_or_token_failure_wins_over_a_session_mismatch() {
        let body = batch_with_sessions(&["s2"]);
        let origin_err = run("https://evil.test", "x", &body, false, &limits());
        assert_eq!(origin_err, Err(Rejection::OriginNotAllowed));

        let expired = turmeric_token::mint(
            &Claims {
                kid: "k1".into(),
                project: "dev".into(),
                origin: ORIGIN.into(),
                session_id: "s1".into(),
                user: None,
                iat: NOW - 7200,
                exp: NOW - 3600,
            },
            KEY,
        );
        let token_err = run(ORIGIN, &expired, &body, false, &limits());
        assert_eq!(token_err, Err(Rejection::Token(TokenError::Expired)));
    }

    #[test]
    fn a_batch_over_the_event_count_is_413() {
        let mut few = limits();
        few.max_events_per_batch = 2;
        let err = run(ORIGIN, &token(ORIGIN, "dev"), &batch_json(3), false, &few);
        assert_eq!(err, Err(Rejection::TooManyEvents));
        assert_eq!(Rejection::TooManyEvents.status(), 413);
    }

    #[test]
    fn a_payload_plus_its_message_id_header_over_the_nats_max_payload_is_413() {
        let msg_id = format!("dev:{BATCH_ID}:events:v2");
        let overhead = msg_id_overhead(&msg_id);
        assert_eq!(overhead, msg_id.len() + 27);
        let fits = 1_048_576 - overhead;
        assert_eq!(check_publishable(fits, &msg_id, 1_048_576), Ok(()));
        assert_eq!(
            check_publishable(fits + 1, &msg_id, 1_048_576),
            Err(Rejection::PayloadTooLarge)
        );
        assert_eq!(Rejection::PayloadTooLarge.status(), 413);
        assert_eq!(Rejection::PayloadTooLarge.error_key(), "payload_too_large");
    }

    #[test]
    fn a_non_uuid_batch_id_is_400() {
        // A server-side integration that numbers its batches "1", "2", … and a
        // header injection attempt are both refused before publish or quota.
        for bad_id in ["1", "b1\r\nNats-Msg-Id: other"] {
            let body = serde_json::to_vec(&serde_json::json!({
                "batch_id": bad_id,
                "sent_at": "2026-10-20T12:00:00.000Z",
                "attempt": 1,
                "sdk": {"name": "turmeric-js", "version": "0.1.0"},
                "events": [],
            }))
            .unwrap();
            let err = run(ORIGIN, &token(ORIGIN, "dev"), &body, false, &limits());
            assert_eq!(err, Err(Rejection::Malformed), "{bad_id}");
        }
        assert_eq!(Rejection::Malformed.status(), 400);
        assert_eq!(Rejection::Malformed.error_key(), "malformed_batch");
    }

    #[test]
    fn a_malformed_json_body_is_400() {
        let err = run(
            ORIGIN,
            &token(ORIGIN, "dev"),
            b"{not json",
            false,
            &limits(),
        );
        assert_eq!(err, Err(Rejection::Malformed));
        assert_eq!(Rejection::Malformed.status(), 400);
    }

    fn record(channel: &str) -> serde_json::Value {
        match channel {
            "network" => serde_json::json!({
                "uuid": "0f0d4a7e-6b1a-4e0e-9a55-2a5c8b1d9e11",
                "ts": "2026-10-20T12:00:00.000Z",
                "session_id": "s1",
                "distinct_id": "anon",
                "method": "GET",
                "url": "https://api.example/v1",
                "status": 200,
                "initiator": "fetch",
                "start": 1.0,
                "duration": 2.0,
                "timing": {"dns": null, "connect": null, "tls": null, "request": null, "response": null},
                "request_headers": {},
                "response_headers": {},
                "request_body": null,
                "response_body": null,
                "trace_id": null,
                "span_id": null,
                "error": null
            }),
            "errors" => serde_json::json!({
                "uuid": "0f0d4a7e-6b1a-4e0e-9a55-2a5c8b1d9e22",
                "ts": "2026-10-20T12:00:00.000Z",
                "session_id": "s1",
                "distinct_id": "anon",
                "kind": "exception",
                "level": null,
                "message": "boom",
                "type": "TypeError",
                "stack": [],
                "args": [],
                "url": "https://app.example/",
                "release": ""
            }),
            "vitals" => serde_json::json!({
                "uuid": "0f0d4a7e-6b1a-4e0e-9a55-2a5c8b1d9e33",
                "ts": "2026-10-20T12:00:00.000Z",
                "session_id": "s1",
                "distinct_id": "anon",
                "name": "lcp",
                "value": 100.0,
                "rating": "good",
                "navigation_type": "navigate",
                "attribution": {
                    "input_delay": null, "processing_duration": null, "presentation_delay": null,
                    "interaction_target": null, "time_to_first_byte": null, "resource_load_delay": null,
                    "resource_load_duration": null, "element_render_delay": null, "element": null,
                    "resource_url": null, "largest_shift_target": null, "largest_shift_value": null,
                    "load_state": null, "dns_duration": null, "connection_duration": null,
                    "request_duration": null, "waiting_duration": null, "cache_duration": null
                },
                "loaf_scripts": [],
                "profile": null
            }),
            _ => unreachable!(),
        }
    }

    #[test]
    fn each_non_empty_channel_is_published_with_its_own_message_id() {
        let mut body = serde_json::json!({
            "batch_id": BATCH_ID,
            "sent_at": "2026-10-20T12:00:00.000Z",
            "attempt": 1,
            "sdk": {"name": "turmeric-js", "version": "0.1.0"},
            "events": [{
                "uuid": "0f0d4a7e-6b1a-4e0e-9a55-2a5c8b1d9e11",
                "event": "pageview",
                "ts": "2026-10-20T12:00:00.000Z",
                "distinct_id": "anon",
                "session_id": "s1",
                "properties": {}
            }],
        });
        for channel in ["network", "errors", "vitals"] {
            body[channel] = serde_json::json!([record(channel)]);
        }
        let bytes = serde_json::to_vec(&body).unwrap();
        let channels =
            run_channels(ORIGIN, &token(ORIGIN, "dev"), &bytes, false, &limits()).unwrap();
        let messages = outbound(&channels, 1_048_576, &[]).unwrap();
        let ids: Vec<_> = messages
            .iter()
            .map(|message| message.msg_id.as_str())
            .collect();
        assert_eq!(
            ids,
            [
                format!("dev:{BATCH_ID}:events:v2"),
                format!("dev:{BATCH_ID}:network:v2"),
                format!("dev:{BATCH_ID}:errors:v2"),
                format!("dev:{BATCH_ID}:vitals:v2")
            ]
        );
    }

    /// The stream is shared across projects: the same batch id posted by two
    /// projects must produce two message ids, or JetStream's duplicate window
    /// silently drops the second project's channel.
    #[test]
    fn outbound_msg_id_includes_project() {
        let body = serde_json::json!({
            "batch_id": BATCH_ID,
            "sent_at": "2026-10-20T12:00:00.000Z",
            "attempt": 1,
            "sdk": {"name": "turmeric-js", "version": "0.1.0"},
            "events": [{
                "uuid": "0f0d4a7e-6b1a-4e0e-9a55-2a5c8b1d9e11",
                "event": "pageview",
                "ts": "2026-10-20T12:00:00.000Z",
                "distinct_id": "anon",
                "session_id": "s1",
                "properties": {}
            }],
        });
        let bytes = serde_json::to_vec(&body).unwrap();
        let mut ids = Vec::new();
        for project in ["dev", "beta"] {
            let channels = accept(
                &limits(),
                &ProjectIdentity {
                    project_id: project.into(),
                    allowed_origins: vec![ORIGIN.into(), "http://localhost:4173".into()],
                },
                &keys,
                Request {
                    token: &token(ORIGIN, project),
                    origin: ORIGIN,
                    body: &bytes,
                    gzipped: false,
                    facts: RequestFacts::default(),
                    received_at: received(),
                },
            )
            .unwrap();
            ids.push(
                outbound(&channels, 1_048_576, &[])
                    .unwrap()
                    .into_iter()
                    .map(|message| message.msg_id)
                    .collect::<Vec<_>>(),
            );
        }
        assert_eq!(ids[0], [format!("dev:{BATCH_ID}:events:v2")]);
        assert_eq!(ids[1], [format!("beta:{BATCH_ID}:events:v2")]);
    }

    #[test]
    fn an_empty_channel_is_not_published() {
        let channels = run_channels(
            ORIGIN,
            &token(ORIGIN, "dev"),
            &batch_json(0),
            false,
            &limits(),
        )
        .unwrap();
        assert!(outbound(&channels, 1_048_576, &[]).unwrap().is_empty());
    }

    #[test]
    fn an_oversized_channel_is_413_payload_too_large() {
        let channels = run_channels(
            ORIGIN,
            &token(ORIGIN, "dev"),
            &batch_json(1),
            false,
            &limits(),
        )
        .unwrap();
        let err = outbound(&channels, 8, &[]);
        assert_eq!(err, Err(Rejection::PayloadTooLarge));
    }

    /// A channel that no longer fits under the longer scoped header is still
    /// admitted when it fits under a pre-scoping id: the probe decides whether
    /// it already landed before the scoped header can refuse the retry.
    #[test]
    fn a_scoped_channel_over_the_cap_is_allowed_when_a_legacy_id_fits() {
        let mut body: serde_json::Value = serde_json::from_slice(&batch_json(1)).unwrap();
        body["events"][0]["properties"]["blob"] = serde_json::Value::String("x".repeat(400));
        let body = serde_json::to_vec(&body).unwrap();
        let channels =
            run_channels(ORIGIN, &token(ORIGIN, "dev"), &body, false, &limits()).unwrap();
        let payload = serde_json::to_vec(&channels.events).unwrap().len();
        let scoped = format!("dev:{BATCH_ID}:events:v2");
        let legacy = format!("{BATCH_ID}:events");
        let max = payload + 27 + scoped.len() - 1;
        assert!(payload + 27 + legacy.len() <= max);
        assert_eq!(
            outbound(&channels, max, &[]),
            Err(Rejection::PayloadTooLarge),
            "without a legacy spelling the longer scoped header refuses it"
        );
        assert!(
            outbound(&channels, max, &[BATCH_ID.to_string()]).is_ok(),
            "the legacy id fits, so the probe gets its chance"
        );
    }

    #[test]
    fn too_many_network_records_is_413() {
        let mut few = limits();
        few.max_events_per_batch = 1;
        let body = serde_json::json!({
            "batch_id": BATCH_ID,
            "sent_at": "2026-10-20T12:00:00.000Z",
            "attempt": 1,
            "sdk": {"name": "turmeric-js", "version": "0.1.0"},
            "events": [],
            "network": [record("network"), record("network")],
        });
        let err = run(
            ORIGIN,
            &token(ORIGIN, "dev"),
            &serde_json::to_vec(&body).unwrap(),
            false,
            &few,
        );
        assert_eq!(err, Err(Rejection::TooManyEvents));
    }

    #[test]
    fn a_network_record_on_another_session_rejects_the_batch() {
        let mut record = record("network");
        record["session_id"] = serde_json::json!("other");
        let body = serde_json::json!({
            "batch_id": BATCH_ID,
            "sent_at": "2026-10-20T12:00:00.000Z",
            "attempt": 1,
            "sdk": {"name": "turmeric-js", "version": "0.1.0"},
            "events": [],
            "network": [record],
        });
        let err = run(
            ORIGIN,
            &token(ORIGIN, "dev"),
            &serde_json::to_vec(&body).unwrap(),
            false,
            &limits(),
        );
        assert_eq!(err, Err(Rejection::SessionMismatch));
    }
}

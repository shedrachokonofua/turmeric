//! Turns a verified SDK batch into the [`IngestedBatch`] the worker consumes.
//! Everything that depends on the server clock, the token, or request headers
//! is decided here, so the handler is only a sequence of steps.

use chrono::{DateTime, Duration, Utc};
use serde_json::{Map, Value, json};
use thiserror::Error;
use turmeric_protocol::bots;
use turmeric_protocol::ingested::{
    IngestedAttribution, IngestedBatch, IngestedBody, IngestedErrorRecord, IngestedErrors,
    IngestedEvent, IngestedLoafScript, IngestedNetwork, IngestedNetworkRecord, IngestedStackFrame,
    IngestedTiming, IngestedVitalRecord, IngestedVitals,
};
use turmeric_protocol::redact::{redact_headers, redact_text, redact_url};
use turmeric_protocol::wire::{
    Batch, CapturedBody, ErrorRecord, Event, EventProperties, LoafScript, NetworkRecord,
    ResourceTiming, VitalAttribution, VitalRecord,
};
use turmeric_token::Claims;
use uuid::Uuid;
use woothee::parser::Parser;

/// Events dated further back than this from receipt are dropped. It matches
/// the SDK outbox's 24 h retention plus slack for clock error: an older event
/// would be stored in a partition whose expiry has already passed.
pub const TS_HORIZON_SECS: i64 = 25 * 3600;

/// Client clocks are corrected by `received_at - sent_at`. The result is the
/// batch's skew: positive when the client clock runs ahead of ingest.
pub fn batch_skew_ms(received_at: DateTime<Utc>, sent_at: DateTime<Utc>) -> i64 {
    (received_at - sent_at).num_milliseconds()
}

/// Shifts `client_ts` by the batch skew, then clamps to `received_at` so an
/// event can never be dated in the future. Returns `None` when the corrected
/// time falls before `received_at - horizon`.
pub fn corrected_ts(
    client_ts: DateTime<Utc>,
    skew_ms: i64,
    received_at: DateTime<Utc>,
    horizon: Duration,
) -> Option<DateTime<Utc>> {
    let shifted = client_ts + Duration::milliseconds(skew_ms);
    let ts = shifted.min(received_at);
    (ts >= received_at - horizon).then_some(ts)
}

/// Lowercases an id and keeps it only when it is exactly `len` hex digits.
/// A malformed id is cleared rather than rejected, so one bad trace field
/// cannot drop an otherwise valid event.
pub fn normalize_hex_id(raw: &str, len: usize) -> String {
    let lowered = raw.to_ascii_lowercase();
    let well_formed = lowered.len() == len && lowered.bytes().all(|b| b.is_ascii_hexdigit());
    if well_formed { lowered } else { String::new() }
}

/// Trims an event name. Returns `None` when nothing is left, because an
/// unnamed event cannot be queried or counted.
pub fn normalize_event_name(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

/// Request facts that arrive in headers rather than the payload.
#[derive(Debug, Clone, Copy, Default)]
pub struct RequestFacts<'a> {
    pub user_agent: Option<&'a str>,
    pub country: Option<&'a str>,
}

/// A batch that cannot be normalized at all. Malformed events are not an
/// error: they are dropped one by one, so a single bad event never rejects
/// the batch.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum NormalizeError {
    #[error("batch_id must not be empty")]
    EmptyBatchId,
    /// The wire contract fixes `batch_id` to a UUID: it is the project-scoped
    /// JetStream dedupe key and the ingestion-warning identity, and a UUID is
    /// always a header-safe token.
    #[error("batch_id must be a UUID")]
    BatchIdNotUuid,
    #[error("sent_at is not RFC 3339")]
    SentAt,
}

/// The four channels of one accepted batch. An empty channel is not published.
/// `batch_uuid` is the `batch_id` parsed once here, so later stages (message
/// ids, ingestion warnings) never re-parse what normalization proved.
#[derive(Debug, Clone, PartialEq)]
pub struct Channels {
    pub batch_uuid: uuid::Uuid,
    pub events: IngestedBatch,
    pub network: IngestedNetwork,
    pub errors: IngestedErrors,
    pub vitals: IngestedVitals,
}

impl std::ops::Deref for Channels {
    type Target = IngestedBatch;

    fn deref(&self) -> &IngestedBatch {
        &self.events
    }
}

impl std::ops::DerefMut for Channels {
    fn deref_mut(&mut self) -> &mut IngestedBatch {
        &mut self.events
    }
}

/// Builds the channel messages the worker consumes. `claims` is the verified
/// token: its user, session and project override anything the payload says.
/// A record that cannot be stored is dropped, the same way an event is.
pub fn normalize_batch(
    batch: Batch,
    claims: &Claims,
    facts: RequestFacts<'_>,
    received_at: DateTime<Utc>,
) -> Result<Channels, NormalizeError> {
    normalize(
        batch,
        claims,
        facts,
        received_at,
        Some(Duration::seconds(TS_HORIZON_SECS)),
    )
}

/// Re-normalizes a matching retry of an already-admitted batch. The age
/// horizon does not apply: the retained decision and record timestamps keep
/// the batch valid past it, and the caller re-applies them afterwards.
pub(crate) fn normalize_retained_batch(
    batch: Batch,
    claims: &Claims,
    facts: RequestFacts<'_>,
    received_at: DateTime<Utc>,
) -> Result<Channels, NormalizeError> {
    normalize(batch, claims, facts, received_at, None)
}

fn normalize(
    batch: Batch,
    claims: &Claims,
    facts: RequestFacts<'_>,
    received_at: DateTime<Utc>,
    horizon: Option<Duration>,
) -> Result<Channels, NormalizeError> {
    if batch.batch_id.is_empty() {
        return Err(NormalizeError::EmptyBatchId);
    }
    let batch_uuid =
        uuid::Uuid::parse_str(&batch.batch_id).map_err(|_| NormalizeError::BatchIdNotUuid)?;
    let sent_at = parse_time(&batch.sent_at).ok_or(NormalizeError::SentAt)?;
    let skew_ms = batch_skew_ms(received_at, sent_at);
    let request_props = request_properties(facts);
    let device_type = request_props
        .get(bots::DEVICE_TYPE_PROPERTY)
        .and_then(Value::as_str);
    let automated = bots::classify(facts.user_agent, device_type);
    let ctx = EventContext {
        claims,
        attempt: batch.attempt,
        skew_ms,
        received_at,
        horizon,
        request_props: &request_props,
        automated,
    };
    let events = batch
        .events
        .into_iter()
        .filter_map(|event| normalize_event(event, &ctx))
        .collect();
    let network = batch
        .network
        .into_iter()
        .filter_map(|record| normalize_network(record, &ctx))
        .collect();
    let errors = batch
        .errors
        .into_iter()
        .filter_map(|record| normalize_error(record, &ctx))
        .collect();
    let vitals = batch
        .vitals
        .into_iter()
        .filter_map(|record| normalize_vital(record, &ctx))
        .collect();
    let envelope = Envelope {
        batch_id: batch_uuid.to_string(),
        project_id: claims.project.clone(),
        received_at,
        sent_at,
        skew_ms,
        attempt: batch.attempt,
        token_session_id: claims.session_id.clone(),
        token_user: claims.user.clone(),
    };
    Ok(Channels {
        batch_uuid,
        events: IngestedBatch {
            batch_id: envelope.batch_id.clone(),
            project_id: envelope.project_id.clone(),
            received_at: envelope.received_at,
            sent_at: envelope.sent_at,
            skew_ms: envelope.skew_ms,
            attempt: envelope.attempt,
            token_session_id: envelope.token_session_id.clone(),
            token_user: envelope.token_user.clone(),
            events,
        },
        network: IngestedNetwork {
            batch_id: envelope.batch_id.clone(),
            project_id: envelope.project_id.clone(),
            received_at: envelope.received_at,
            sent_at: envelope.sent_at,
            skew_ms: envelope.skew_ms,
            attempt: envelope.attempt,
            token_session_id: envelope.token_session_id.clone(),
            token_user: envelope.token_user.clone(),
            records: network,
        },
        errors: IngestedErrors {
            batch_id: envelope.batch_id.clone(),
            project_id: envelope.project_id.clone(),
            received_at: envelope.received_at,
            sent_at: envelope.sent_at,
            skew_ms: envelope.skew_ms,
            attempt: envelope.attempt,
            token_session_id: envelope.token_session_id.clone(),
            token_user: envelope.token_user.clone(),
            records: errors,
        },
        vitals: IngestedVitals {
            batch_id: envelope.batch_id,
            project_id: envelope.project_id,
            received_at: envelope.received_at,
            sent_at: envelope.sent_at,
            skew_ms: envelope.skew_ms,
            attempt: envelope.attempt,
            token_session_id: envelope.token_session_id,
            token_user: envelope.token_user,
            records: vitals,
        },
    })
}

struct Envelope {
    batch_id: String,
    project_id: String,
    received_at: DateTime<Utc>,
    sent_at: DateTime<Utc>,
    skew_ms: i64,
    attempt: u32,
    token_session_id: String,
    token_user: Option<String>,
}

struct EventContext<'a> {
    claims: &'a Claims,
    attempt: u32,
    skew_ms: i64,
    received_at: DateTime<Utc>,
    /// `None` re-normalizes a retained retry, whose records may have aged
    /// past the first-delivery horizon.
    horizon: Option<Duration>,
    request_props: &'a Map<String, Value>,
    /// The batch's bot verdict, computed once from the request User-Agent.
    automated: bool,
}

/// Returns `None` for an event that cannot be stored: a bad UUID, an empty
/// name, an unparseable time, or a time older than the horizon. A long event
/// name or `$pathname` is stored unchanged: dropping the event would lose a
/// pageview, click or identify the sender validly captured, and cutting the
/// value would merge two distinct URLs into one path step and break exact
/// anchors and equality filters. `turmeric_protocol::MAX_PATH_LABEL_BYTES`
/// bounds a Paths step label at query time instead, where an over-long value
/// is refused loudly and only for the path that would carry it.
fn normalize_event(event: Event, ctx: &EventContext<'_>) -> Option<IngestedEvent> {
    let uuid = Uuid::parse_str(&event.uuid).ok()?;
    let name = normalize_event_name(&event.event)?;
    let client_ts = parse_time(&event.ts)?;
    let ts = ctx.ts(client_ts)?;

    let mut props = event.properties;
    let groups = props.groups.take().unwrap_or_default();
    let release = props.release.take().unwrap_or_default();
    let trace_id = normalize_hex_id(&props.trace_id.take().unwrap_or_default(), 32);
    let span_id = normalize_hex_id(&props.span_id.take().unwrap_or_default(), 16);
    redact_properties(&mut props);
    // Ingest owns the taxonomy inputs. A client's `$device_type` is dropped, so
    // only the User-Agent category can set it; the row is then classified from
    // request facts alone. Request facts also win over a client `$bot`, and a
    // client `$raw_user_agent` is removed.
    props.extra.remove(bots::DEVICE_TYPE_PROPERTY);
    props.extra.extend(ctx.request_props.clone());
    props
        .extra
        .insert(bots::BOT_PROPERTY.to_owned(), json!(ctx.automated));
    props.extra.remove(bots::RAW_USER_AGENT_PROPERTY);
    props
        .extra
        .insert("$delivery_attempt".to_owned(), json!(ctx.attempt));
    // Preserve the payload identity before the authenticated edge user wins.
    // Never accept a client-supplied value for this internal property.
    props.extra.remove("$edge_anon_distinct_id");
    if ctx
        .claims
        .user
        .as_ref()
        .is_some_and(|user| user != &event.distinct_id)
    {
        props
            .extra
            .insert("$edge_anon_distinct_id".into(), json!(event.distinct_id));
    }

    Some(IngestedEvent {
        uuid,
        event: name,
        distinct_id: ctx.claims.user.clone().unwrap_or(event.distinct_id),
        session_id: event.session_id,
        client_ts,
        ts,
        properties: properties_map(&props),
        groups,
        release,
        trace_id,
        span_id,
    })
}

fn record_ts(raw: &str, ctx: &EventContext<'_>) -> Option<(DateTime<Utc>, DateTime<Utc>)> {
    let client_ts = parse_time(raw)?;
    let ts = ctx.ts(client_ts)?;
    Some((client_ts, ts))
}

impl EventContext<'_> {
    /// Skew-corrects a client timestamp and drops it when the first-delivery
    /// horizon excludes it. A retained retry has no horizon: its records are
    /// valid while their retained decision and timestamp are.
    fn ts(&self, client_ts: DateTime<Utc>) -> Option<DateTime<Utc>> {
        match self.horizon {
            Some(horizon) => corrected_ts(client_ts, self.skew_ms, self.received_at, horizon),
            None => Some((client_ts + Duration::milliseconds(self.skew_ms)).min(self.received_at)),
        }
    }
}

fn enum_name<T: serde::Serialize>(value: T) -> String {
    serde_json::to_value(value)
        .ok()
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_default()
}

/// Returns `None` for a record that cannot be stored: a bad UUID or a time
/// older than the horizon. URLs, bodies and headers take the redaction floor.
fn normalize_network(
    record: NetworkRecord,
    ctx: &EventContext<'_>,
) -> Option<IngestedNetworkRecord> {
    let uuid = Uuid::parse_str(&record.uuid).ok()?;
    let (client_ts, ts) = record_ts(&record.ts, ctx)?;
    Some(IngestedNetworkRecord {
        interaction_id: record
            .interaction_id
            .as_deref()
            .and_then(|v| Uuid::parse_str(v).ok())
            .map(|id| id.to_string())
            .unwrap_or_default(),
        uuid,
        distinct_id: ctx.claims.user.clone().unwrap_or(record.distinct_id),
        session_id: record.session_id,
        client_ts,
        ts,
        method: record.method,
        url: redact_url(&record.url),
        status: record.status,
        initiator: enum_name(record.initiator),
        start: record.start,
        duration: record.duration,
        timing: timing_of(record.timing),
        request_headers: redact_headers(&record.request_headers),
        response_headers: redact_headers(&record.response_headers),
        request_body: record.request_body.map(body_of),
        response_body: record.response_body.map(body_of),
        trace_id: normalize_hex_id(&record.trace_id.unwrap_or_default(), 32),
        span_id: normalize_hex_id(&record.span_id.unwrap_or_default(), 16),
        error: record.error.as_deref().map(redact_text),
    })
}

fn timing_of(timing: ResourceTiming) -> IngestedTiming {
    IngestedTiming {
        dns: timing.dns,
        connect: timing.connect,
        tls: timing.tls,
        request: timing.request,
        response: timing.response,
    }
}

fn body_of(body: CapturedBody) -> IngestedBody {
    IngestedBody {
        body: body.body.as_deref().map(redact_text),
        truncated: body.truncated,
        original_size: body.original_size,
    }
}

fn normalize_error(record: ErrorRecord, ctx: &EventContext<'_>) -> Option<IngestedErrorRecord> {
    let uuid = Uuid::parse_str(&record.uuid).ok()?;
    let (client_ts, ts) = record_ts(&record.ts, ctx)?;
    Some(IngestedErrorRecord {
        interaction_id: record
            .interaction_id
            .as_deref()
            .and_then(|v| Uuid::parse_str(v).ok())
            .map(|id| id.to_string())
            .unwrap_or_default(),
        uuid,
        distinct_id: ctx.claims.user.clone().unwrap_or(record.distinct_id),
        session_id: record.session_id,
        client_ts,
        ts,
        kind: enum_name(record.kind),
        level: record.level.map(enum_name),
        count: record.count,
        message: redact_text(&record.message),
        type_name: record.type_name,
        stack: record
            .stack
            .into_iter()
            .map(|frame| IngestedStackFrame {
                url: redact_url(&frame.url),
                function: frame.function,
                line: frame.line,
                column: frame.column,
            })
            .collect(),
        args: record.args.iter().map(|arg| redact_text(arg)).collect(),
        url: redact_url(&record.url),
        release: record.release,
    })
}

fn normalize_vital(record: VitalRecord, ctx: &EventContext<'_>) -> Option<IngestedVitalRecord> {
    let uuid = Uuid::parse_str(&record.uuid).ok()?;
    let (client_ts, ts) = record_ts(&record.ts, ctx)?;
    Some(IngestedVitalRecord {
        uuid,
        distinct_id: ctx.claims.user.clone().unwrap_or(record.distinct_id),
        session_id: record.session_id,
        client_ts,
        ts,
        name: enum_name(record.name),
        value: record.value,
        rating: record.rating.map(enum_name),
        navigation_type: record.navigation_type,
        attribution: attribution_of(record.attribution),
        loaf_scripts: record.loaf_scripts.into_iter().map(script_of).collect(),
        profile: record.profile.as_deref().map(redact_url),
        url: redact_url(&record.url),
        release: record.release,
    })
}

fn attribution_of(attribution: VitalAttribution) -> IngestedAttribution {
    IngestedAttribution {
        input_delay: attribution.input_delay,
        processing_duration: attribution.processing_duration,
        presentation_delay: attribution.presentation_delay,
        interaction_target: attribution.interaction_target.as_deref().map(redact_text),
        time_to_first_byte: attribution.time_to_first_byte,
        resource_load_delay: attribution.resource_load_delay,
        resource_load_duration: attribution.resource_load_duration,
        element_render_delay: attribution.element_render_delay,
        element: attribution.element.as_deref().map(redact_text),
        resource_url: attribution.resource_url.as_deref().map(redact_url),
        largest_shift_target: attribution.largest_shift_target.as_deref().map(redact_text),
        largest_shift_value: attribution.largest_shift_value,
        load_state: attribution.load_state,
        dns_duration: attribution.dns_duration,
        connection_duration: attribution.connection_duration,
        request_duration: attribution.request_duration,
        waiting_duration: attribution.waiting_duration,
        cache_duration: attribution.cache_duration,
    }
}

fn script_of(script: LoafScript) -> IngestedLoafScript {
    IngestedLoafScript {
        source_url: redact_url(&script.source_url),
        function: script.function,
        invoker: script.invoker,
        invoker_type: script.invoker_type,
        start: script.start,
        duration: script.duration,
        forced_style_and_layout_duration: script.forced_style_and_layout_duration,
    }
}

/// Redacts the properties the spec names. Every other property passes through
/// as sent, so a redaction rule cannot silently drop unrelated data.
fn redact_properties(props: &mut EventProperties) {
    redact_with(&mut props.current_url, redact_url);
    redact_with(&mut props.pathname, redact_url);
    redact_with(&mut props.referrer, redact_url);
    redact_with(&mut props.el_name, redact_text);
    redact_with(&mut props.el_text, redact_text);
    for element in props.elements.iter_mut().flatten() {
        redact_with(&mut element.text, redact_text);
        for value in element.attributes.values_mut() {
            *value = redact_text(value);
        }
    }
}

fn redact_with(slot: &mut Option<String>, redact: fn(&str) -> String) {
    if let Some(value) = slot {
        *value = redact(value);
    }
}

fn properties_map(props: &EventProperties) -> Map<String, Value> {
    let Value::Object(map) =
        serde_json::to_value(props).expect("event properties serialize to JSON")
    else {
        unreachable!("a struct serializes to a JSON object");
    };
    map
}

/// The properties that come from the request, the same for every event in it.
fn request_properties(facts: RequestFacts<'_>) -> Map<String, Value> {
    let mut props = Map::new();
    if let Some(agent) = facts.user_agent.and_then(|ua| Parser::new().parse(ua)) {
        insert_known(&mut props, "$browser", agent.name);
        insert_known(&mut props, "$browser_version", agent.version);
        insert_known(&mut props, "$os", agent.os);
        if let Some(device) = device_type(agent.category) {
            props.insert("$device_type".to_owned(), json!(device));
        }
    }
    if let Some(code) = facts.country.and_then(country_code) {
        props.insert("$country".to_owned(), json!(code));
    }
    props
}

/// woothee reports `UNKNOWN` for anything it cannot classify, which is not a
/// browser or OS name worth storing.
fn insert_known(props: &mut Map<String, Value>, key: &str, value: &str) {
    if !value.is_empty() && value != "UNKNOWN" {
        props.insert(key.to_owned(), json!(value));
    }
}

fn device_type(category: &str) -> Option<&'static str> {
    match category {
        "pc" => Some("desktop"),
        "smartphone" | "mobilephone" => Some("mobile"),
        "crawler" => Some("bot"),
        _ => None,
    }
}

/// `CF-IPCountry` is two ASCII letters. Cloudflare sends `XX` for an unknown
/// address and `T1` for Tor, and neither is a country.
fn country_code(raw: &str) -> Option<String> {
    let well_formed = raw.len() == 2 && raw.bytes().all(|b| b.is_ascii_alphabetic());
    (well_formed && !raw.eq_ignore_ascii_case("XX")).then(|| raw.to_ascii_uppercase())
}

fn parse_time(raw: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(raw)
        .ok()
        .map(|time| time.with_timezone(&Utc))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use serde_json::json;

    const SENT: &str = "2026-10-20T12:00:00.000Z";
    const UUID: &str = "0f0d4a7e-6b1a-4e0e-9a55-2a5c8b1d9e11";
    const BATCH_ID: &str = "6f1c3a9e-2b7d-4c1a-8e5f-0d9a7b3c2e14";

    fn at(ms: i64) -> DateTime<Utc> {
        Utc.timestamp_millis_opt(1_792_454_400_000 + ms).unwrap()
    }

    fn received() -> DateTime<Utc> {
        parse_time(SENT).unwrap() + Duration::seconds(2)
    }

    fn claims(user: Option<&str>) -> Claims {
        Claims {
            kid: "k1".into(),
            project: "dev".into(),
            origin: "http://127.0.0.1:4173".into(),
            session_id: "token-session".into(),
            user: user.map(Into::into),
            iat: 0,
            exp: i64::MAX,
        }
    }

    fn batch(events: Value) -> Batch {
        serde_json::from_value(json!({
            "batch_id": BATCH_ID,
            "sent_at": SENT,
            "attempt": 3,
            "sdk": {"name": "turmeric-js", "version": "0.1.0"},
            "events": events,
        }))
        .expect("valid wire batch")
    }

    fn one_event(properties: Value) -> Value {
        json!([{
            "uuid": UUID,
            "event": "click",
            "ts": "2026-10-20T11:59:59.000Z",
            "distinct_id": "anon-1",
            "session_id": "sdk-session",
            "properties": properties,
        }])
    }

    fn normalize_one(
        properties: Value,
        user: Option<&str>,
        facts: RequestFacts<'_>,
    ) -> IngestedEvent {
        let out = normalize_batch(
            batch(one_event(properties)),
            &claims(user),
            facts,
            received(),
        )
        .expect("batch normalizes");
        out.events
            .events
            .into_iter()
            .next()
            .expect("the event survives")
    }

    /// Normalizes raw events and returns the ones that survive.
    fn normalize_events(events: Value) -> Vec<IngestedEvent> {
        let out = normalize_batch(
            batch(events),
            &claims(None),
            RequestFacts::default(),
            received(),
        )
        .expect("batch normalizes");
        out.events.events
    }

    /// An event whose UUID and name are not the fixed ones `one_event` uses.
    fn named_event(uuid: &str, name: &str, properties: Value) -> Value {
        json!({
            "uuid": uuid,
            "event": name,
            "ts": "2026-10-20T11:59:59.000Z",
            "distinct_id": "anon-1",
            "session_id": "sdk-session",
            "properties": properties,
        })
    }

    #[test]
    fn skew_is_received_minus_sent() {
        assert_eq!(batch_skew_ms(at(5_000), at(2_000)), 3_000);
        assert_eq!(batch_skew_ms(at(2_000), at(5_000)), -3_000);
    }

    #[test]
    fn corrected_ts_applies_the_skew() {
        let horizon = Duration::hours(25);
        let ts = corrected_ts(at(1_000), 3_000, at(10_000), horizon);
        assert_eq!(ts, Some(at(4_000)));
    }

    #[test]
    fn corrected_ts_never_passes_received_at() {
        let horizon = Duration::hours(25);
        let ts = corrected_ts(at(9_000), 5_000, at(10_000), horizon);
        assert_eq!(ts, Some(at(10_000)));
    }

    #[test]
    fn corrected_ts_older_than_the_horizon_is_dropped() {
        let horizon = Duration::hours(25);
        let received = at(0);
        let too_old = received - Duration::hours(26);
        assert_eq!(corrected_ts(too_old, 0, received, horizon), None);
    }

    #[test]
    fn corrected_ts_exactly_at_the_horizon_is_kept() {
        let horizon = Duration::hours(25);
        let received = at(0);
        let edge = received - horizon;
        assert_eq!(corrected_ts(edge, 0, received, horizon), Some(edge));
    }

    #[test]
    fn trace_id_is_lowercased_and_kept_at_32_hex() {
        let raw = "0AF7651916CD43DD8448EB211C80319C";
        assert_eq!(
            normalize_hex_id(raw, 32),
            "0af7651916cd43dd8448eb211c80319c"
        );
    }

    #[test]
    fn trace_id_of_the_wrong_length_is_cleared() {
        assert_eq!(normalize_hex_id("0af765", 32), "");
        assert_eq!(
            normalize_hex_id("0af7651916cd43dd8448eb211c80319c00", 32),
            ""
        );
    }

    #[test]
    fn span_id_is_checked_at_16_hex() {
        assert_eq!(normalize_hex_id("B7AD6B7169203331", 16), "b7ad6b7169203331");
        assert_eq!(normalize_hex_id("b7ad6b71692033zz", 16), "");
    }

    #[test]
    fn event_name_is_trimmed_and_empty_names_are_rejected() {
        assert_eq!(
            normalize_event_name("  $pageview "),
            Some("$pageview".into())
        );
        assert_eq!(normalize_event_name("   "), None);
        assert_eq!(normalize_event_name(""), None);
    }

    #[test]
    fn token_user_is_the_distinct_id_over_the_payload() {
        let event = normalize_one(json!({}), Some("ada@example.com"), RequestFacts::default());
        assert_eq!(event.distinct_id, "ada@example.com");
    }

    #[test]
    fn payload_distinct_id_is_kept_when_the_token_has_no_user() {
        let event = normalize_one(json!({}), None, RequestFacts::default());
        assert_eq!(event.distinct_id, "anon-1");
    }

    #[test]
    fn delivery_attempt_records_the_batch_attempt() {
        let event = normalize_one(json!({}), None, RequestFacts::default());
        assert_eq!(event.properties["$delivery_attempt"], json!(3));
    }

    #[test]
    fn groups_and_release_move_out_of_properties() {
        let event = normalize_one(
            json!({"$groups": {"account": "acme"}, "$release": "2026.10.20"}),
            None,
            RequestFacts::default(),
        );
        assert_eq!(
            event.groups.get("account").map(String::as_str),
            Some("acme")
        );
        assert_eq!(event.release, "2026.10.20");
        assert!(!event.properties.contains_key("$groups"));
        assert!(!event.properties.contains_key("$release"));
    }

    #[test]
    fn trace_and_span_ids_are_normalized_and_moved_out_of_properties() {
        let event = normalize_one(
            json!({"$trace_id": "0AF7651916CD43DD8448EB211C80319C", "$span_id": "B7AD6B7169203331"}),
            None,
            RequestFacts::default(),
        );
        assert_eq!(event.trace_id, "0af7651916cd43dd8448eb211c80319c");
        assert_eq!(event.span_id, "b7ad6b7169203331");
        assert!(!event.properties.contains_key("$trace_id"));
    }

    #[test]
    fn url_secrets_and_element_text_are_redacted() {
        let event = normalize_one(
            json!({
                "$current_url": "https://app.test/cb?code=abc123&next=/home",
                "$el_text": "mail ada@example.com",
                "$elements": [{
                    "tag": "input", "nth_child": 1, "nth_of_type": 1, "id": null,
                    "classes": [], "attributes": {"data-card": "4111 1111 1111 1111"},
                    "text": "call 123456789"
                }]
            }),
            None,
            RequestFacts::default(),
        );
        let url = event.properties["$current_url"].as_str().unwrap();
        assert!(
            url.contains("[REDACTED:oauth]") && !url.contains("abc123"),
            "{url}"
        );
        assert_eq!(event.properties["$el_text"], json!("mail [REDACTED:email]"));
        let element = &event.properties["$elements"][0];
        assert_eq!(element["attributes"]["data-card"], json!("[REDACTED:card]"));
        assert_eq!(element["text"], json!("call [REDACTED:digits]"));
    }

    #[test]
    fn user_agent_sets_browser_os_and_device_type() {
        let ua = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36";
        let event = normalize_one(
            json!({}),
            None,
            RequestFacts {
                user_agent: Some(ua),
                country: None,
            },
        );
        assert_eq!(event.properties["$browser"], json!("Chrome"));
        assert_eq!(event.properties["$browser_version"], json!("120.0.0.0"));
        assert_eq!(event.properties["$device_type"], json!("desktop"));
        assert!(event.properties.contains_key("$os"));
        assert_eq!(event.properties["$bot"], json!(false));
        assert!(!event.properties.contains_key("$raw_user_agent"));
    }

    #[test]
    fn crawler_and_headless_user_agents_are_classified_automated() {
        let crawler = "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)";
        let event = normalize_one(
            json!({"$bot": false, "$raw_user_agent": "forged"}),
            None,
            RequestFacts {
                user_agent: Some(crawler),
                country: None,
            },
        );
        assert_eq!(event.properties["$device_type"], json!("bot"));
        assert_eq!(event.properties["$bot"], json!(true));
        assert!(!event.properties.contains_key("$raw_user_agent"));

        let headless = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) HeadlessChrome/120.0.0.0 Safari/537.36";
        let event = normalize_one(
            json!({}),
            None,
            RequestFacts {
                user_agent: Some(headless),
                country: None,
            },
        );
        assert_eq!(event.properties["$bot"], json!(true));
        assert!(!event.properties.contains_key("$raw_user_agent"));

        // The agent is client text and no query reads it, so it is not stored
        // even when it carries a secret or a URL credential.
        for agent in [
            "Mozilla/5.0 (compatible; Googlebot/2.1; alice@example.test)",
            "Googlebot/2.1 (+https://alice:secret@localhost/bot)",
            "Googlebot/2.1 (+https://a.test/?x=ok) (+https://alice:secret@localhost/bot)",
            "WhatsApp secret=hunter2",
        ] {
            let event = normalize_one(
                json!({}),
                None,
                RequestFacts {
                    user_agent: Some(agent),
                    country: None,
                },
            );
            assert_eq!(event.properties["$bot"], json!(true), "{agent}");
            assert!(!event.properties.contains_key("$raw_user_agent"), "{agent}");
        }

        let human = normalize_one(json!({"$bot": true}), None, RequestFacts::default());
        assert_eq!(human.properties["$bot"], json!(false));
        assert!(!human.properties.contains_key("$raw_user_agent"));
    }

    #[test]
    fn a_client_device_type_cannot_mark_a_row_automated() {
        // No User-Agent: only the request can set `$device_type`, so a client's
        // `bot` is dropped and the row stays human.
        let forged = normalize_one(
            json!({"$device_type": "bot"}),
            None,
            RequestFacts::default(),
        );
        assert_eq!(forged.properties["$bot"], json!(false));
        assert!(!forged.properties.contains_key("$device_type"));

        // A browser User-Agent: the request's category replaces the client's.
        let desktop = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36";
        let forged = normalize_one(
            json!({"$device_type": "bot"}),
            None,
            RequestFacts {
                user_agent: Some(desktop),
                country: None,
            },
        );
        assert_eq!(forged.properties["$device_type"], json!("desktop"));
        assert_eq!(forged.properties["$bot"], json!(false));
    }

    #[test]
    fn country_is_uppercased_and_cloudflare_sentinels_are_dropped() {
        let country = |raw| {
            normalize_one(
                json!({}),
                None,
                RequestFacts {
                    user_agent: None,
                    country: Some(raw),
                },
            )
            .properties
            .get("$country")
            .cloned()
        };
        assert_eq!(country("de"), Some(json!("DE")));
        assert_eq!(country("XX"), None);
        assert_eq!(country("T1"), None);
        assert_eq!(country(""), None);
    }

    #[test]
    fn client_cannot_forge_country_or_delivery_attempt() {
        let event = normalize_one(
            json!({"$country": "ZZ", "$delivery_attempt": 99}),
            None,
            RequestFacts {
                user_agent: None,
                country: Some("DE"),
            },
        );
        assert_eq!(event.properties["$country"], json!("DE"));
        assert_eq!(event.properties["$delivery_attempt"], json!(3));
    }

    #[test]
    fn event_with_invalid_uuid_or_empty_name_is_dropped() {
        let events = json!([
            {"uuid": "not-a-uuid", "event": "click", "ts": "2026-10-20T11:59:59.000Z",
             "distinct_id": "a", "session_id": "s", "properties": {}},
            {"uuid": UUID, "event": "   ", "ts": "2026-10-20T11:59:59.000Z",
             "distinct_id": "a", "session_id": "s", "properties": {}},
        ]);
        let out = normalize_batch(
            batch(events),
            &claims(None),
            RequestFacts::default(),
            received(),
        )
        .expect("batch normalizes");
        assert!(out.events.events.is_empty());
    }

    #[test]
    fn malformed_sent_at_rejects_the_batch() {
        let mut bad = batch(json!([]));
        bad.sent_at = "yesterday".into();
        let err = normalize_batch(bad, &claims(None), RequestFacts::default(), received());
        assert_eq!(err, Err(NormalizeError::SentAt));
    }

    #[test]
    fn empty_batch_id_rejects_the_batch() {
        let mut bad = batch(json!([]));
        bad.batch_id = String::new();
        let err = normalize_batch(bad, &claims(None), RequestFacts::default(), received());
        assert_eq!(err, Err(NormalizeError::EmptyBatchId));
    }

    #[test]
    fn a_non_uuid_batch_id_rejects_the_batch() {
        // "1", "2", … is what a server-side integration sends; a header
        // injection attempt fails the same way.
        for bad_id in ["batch-1", "1", "b1\r\nNats-Msg-Id: other"] {
            let mut bad = batch(json!([]));
            bad.batch_id = bad_id.into();
            let err = normalize_batch(bad, &claims(None), RequestFacts::default(), received());
            assert_eq!(err, Err(NormalizeError::BatchIdNotUuid));
        }
    }

    #[test]
    fn a_uuid_batch_id_flows_as_the_parsed_canonical_id() {
        let mut ok = batch(json!([]));
        ok.batch_id = "6F1C3A9E-2B7D-4C1A-8E5F-0D9A7B3C2E14".into();
        let out = normalize_batch(ok, &claims(None), RequestFacts::default(), received())
            .expect("uuid batch id normalizes");
        assert_eq!(out.batch_uuid.to_string(), BATCH_ID);
        assert_eq!(out.events.batch_id, BATCH_ID);
    }

    fn channel_batch(extra: Value) -> Batch {
        let mut value = json!({
            "batch_id": BATCH_ID,
            "sent_at": SENT,
            "attempt": 3,
            "sdk": {"name": "turmeric-js", "version": "0.1.0"},
            "events": [],
        });
        for (key, item) in extra.as_object().unwrap() {
            value[key.as_str()] = item.clone();
        }
        serde_json::from_value(value).expect("valid wire batch")
    }

    #[test]
    fn a_network_record_is_redacted_and_a_bad_one_is_dropped() {
        let out = normalize_batch(
            channel_batch(json!({
                "network": [
                    {
                        "uuid": UUID,
                        "ts": "2026-10-20T11:59:59.000Z",
                        "session_id": "sdk-session",
                        "distinct_id": "anon-1",
                        "method": "POST",
                        "url": "https://api.example/v1?token=abc",
                        "status": 201,
                        "initiator": "fetch",
                        "start": 12.0,
                        "duration": 40.0,
                        "timing": {"dns": 1.0, "connect": null, "tls": null, "request": null, "response": null},
                        "request_headers": {"Authorization": "Bearer secret", "Content-Type": "application/json", "Location": "https://app.example/cb?code=AUTHCODE&state=xyz", "X-User-Email": "alice@example.com"},
                        "response_headers": {"X-Request-Id": "123456789"},
                        "request_body": {"body": "{\"email\":\"ada@example.com\"}", "truncated": false, "original_size": 28},
                        "response_body": null,
                        "trace_id": "0AF7651916CD43DD8448EB211C80319C",
                        "span_id": "not-hex",
                        "error": null
                    },
                    {
                        "uuid": "not-a-uuid",
                        "ts": "2026-10-20T11:59:59.000Z",
                        "session_id": "sdk-session",
                        "distinct_id": "anon-1",
                        "method": "GET",
                        "url": "https://api.example/v2",
                        "status": null,
                        "initiator": "xhr",
                        "start": 0.0,
                        "duration": 0.0,
                        "timing": {"dns": null, "connect": null, "tls": null, "request": null, "response": null},
                        "request_headers": {},
                        "response_headers": {},
                        "request_body": null,
                        "response_body": null,
                        "trace_id": null,
                        "span_id": null,
                        "error": null
                    }
                ]
            })),
            &claims(Some("user-7")),
            RequestFacts::default(),
            received(),
        )
        .expect("batch normalizes");
        assert_eq!(out.network.records.len(), 1);
        let record = &out.network.records[0];
        assert_eq!(record.distinct_id, "user-7");
        assert_eq!(record.url, "https://api.example/v1?token=[REDACTED:oauth]");
        assert_eq!(record.request_headers["Authorization"], "[REDACTED:header]");
        assert_eq!(record.request_headers["Content-Type"], "application/json");
        assert_eq!(record.response_headers["X-Request-Id"], "[REDACTED:digits]");
        assert_eq!(
            record.request_headers["Location"],
            "https://app.example/cb?code=[REDACTED:oauth]&state=[REDACTED:oauth]"
        );
        assert_eq!(record.request_headers["X-User-Email"], "[REDACTED:email]");
        assert_eq!(
            record.request_body.as_ref().unwrap().body.as_deref(),
            Some(r#"{"email":"[REDACTED:email]"}"#)
        );
        assert_eq!(record.trace_id, "0af7651916cd43dd8448eb211c80319c");
        assert_eq!(record.span_id, "");
        assert_eq!(record.initiator, "fetch");
        assert!(out.events.events.is_empty());
    }

    #[test]
    fn an_error_record_redacts_message_args_and_urls() {
        let out = normalize_batch(
            channel_batch(json!({
                "errors": [{
                    "uuid": UUID,
                    "ts": "2026-10-20T11:59:59.000Z",
                    "session_id": "sdk-session",
                    "distinct_id": "anon-1",
                    "kind": "console",
                    "level": "error",
                    "count": 3,
                    "message": "failed for ada@example.com",
                    "type": "TypeError",
                    "stack": [{"url": "https://app.example/app.js?token=abc", "function": "render", "line": 10, "column": 4}],
                    "args": ["token=abc"],
                    "url": "https://app.example/page?code=xyz",
                    "release": "2026.10.20"
                }]
            })),
            &claims(None),
            RequestFacts::default(),
            received(),
        )
        .expect("batch normalizes");
        let record = &out.errors.records[0];
        assert_eq!(record.kind, "console");
        assert_eq!(record.level.as_deref(), Some("error"));
        assert_eq!(record.count, 3);
        assert_eq!(record.type_name, "TypeError");
        assert_eq!(record.message, "failed for [REDACTED:email]");
        assert_eq!(
            record.stack[0].url,
            "https://app.example/app.js?token=[REDACTED:oauth]"
        );
        assert_eq!(record.stack[0].function, "render");
        assert_eq!(record.args, vec!["token=[REDACTED:oauth]".to_owned()]);
        assert_eq!(record.url, "https://app.example/page?code=[REDACTED:oauth]");
        assert_eq!(record.release, "2026.10.20");
    }

    #[test]
    fn an_old_error_is_dropped() {
        let out = normalize_batch(
            channel_batch(json!({
                "errors": [{
                    "uuid": UUID,
                    "ts": "2026-10-18T12:00:00.000Z",
                    "session_id": "sdk-session",
                    "distinct_id": "anon-1",
                    "kind": "exception",
                    "level": null,
                    "message": "old",
                    "type": "",
                    "stack": [],
                    "args": [],
                    "url": "",
                    "release": ""
                }]
            })),
            &claims(None),
            RequestFacts::default(),
            received(),
        )
        .expect("batch normalizes");
        assert!(out.errors.records.is_empty());
    }

    #[test]
    fn a_vital_redacts_attribution_and_the_profile() {
        let out = normalize_batch(
            channel_batch(json!({
                "vitals": [{
                    "uuid": UUID,
                    "ts": "2026-10-20T11:59:59.000Z",
                    "session_id": "sdk-session",
                    "distinct_id": "anon-1",
                    "name": "inp",
                    "value": 180.0,
                    "rating": "needs-improvement",
                    "navigation_type": "navigate",
                    "attribution": {
                        "input_delay": 20.0,
                        "processing_duration": null,
                        "presentation_delay": null,
                        "interaction_target": "button ada@example.com",
                        "time_to_first_byte": null,
                        "resource_load_delay": null,
                        "resource_load_duration": null,
                        "element_render_delay": null,
                        "element": null,
                        "resource_url": "https://cdn.example/a.js?token=abc",
                        "largest_shift_target": null,
                        "largest_shift_value": null,
                        "load_state": null,
                        "dns_duration": null,
                        "connection_duration": null,
                        "request_duration": null,
                        "waiting_duration": null,
                        "cache_duration": null
                    },
                    "loaf_scripts": [{
                        "source_url": "https://cdn.example/a.js?code=abc",
                        "function": "onClick",
                        "invoker": "BUTTON.onclick",
                        "invoker_type": "event-listener",
                        "start": 1.0,
                        "duration": 2.0,
                        "forced_style_and_layout_duration": 0.5
                    }],
                    "profile": "profiles/user@example.com",
                    "url": "https://app.example/threads/1?token=secret123",
                    "release": "2026.12.07"
                }]
            })),
            &claims(None),
            RequestFacts::default(),
            received(),
        )
        .expect("batch normalizes");
        let record = &out.vitals.records[0];
        assert_eq!(record.name, "inp");
        assert_eq!(record.rating.as_deref(), Some("needs-improvement"));
        assert_eq!(
            record.attribution.interaction_target.as_deref(),
            Some("button [REDACTED:email]")
        );
        assert_eq!(
            record.attribution.resource_url.as_deref(),
            Some("https://cdn.example/a.js?token=[REDACTED:oauth]")
        );
        assert_eq!(
            record.loaf_scripts[0].source_url,
            "https://cdn.example/a.js?code=[REDACTED:oauth]"
        );
        assert_eq!(record.loaf_scripts[0].function, "onClick");
        assert_eq!(record.profile.as_deref(), Some("profiles/[REDACTED:email]"));
        assert_eq!(
            record.url,
            "https://app.example/threads/1?token=[REDACTED:oauth]"
        );
        assert_eq!(record.release, "2026.12.07");
    }

    #[test]
    fn an_old_sdk_batch_without_channels_stays_empty() {
        let out = normalize_batch(
            batch(json!([])),
            &claims(None),
            RequestFacts::default(),
            received(),
        )
        .expect("batch normalizes");
        assert!(out.network.records.is_empty());
        assert!(out.errors.records.is_empty());
        assert!(out.vitals.records.is_empty());
    }

    #[test]
    fn a_pathname_at_the_label_cap_is_stored_unchanged() {
        let cap = turmeric_protocol::MAX_PATH_LABEL_BYTES;
        let path = format!("/{}/x", "a".repeat(cap - 3));
        assert_eq!(path.len(), cap);
        let event = normalize_one(json!({ "$pathname": path }), None, RequestFacts::default());
        assert_eq!(event.properties["$pathname"].as_str().unwrap(), path);
    }

    #[test]
    fn a_pathname_past_the_label_cap_is_stored_unchanged() {
        let cap = turmeric_protocol::MAX_PATH_LABEL_BYTES;
        let over = format!("/{}/x", "a".repeat(cap - 2));
        assert_eq!(over.len(), cap + 1);
        let kept = normalize_events(json!([
            named_event(UUID, "over", json!({ "$pathname": over.clone() })),
            named_event(
                "1f0d4a7e-6b1a-4e0e-9a55-2a5c8b1d9e12",
                "under",
                json!({ "$pathname": "/short" }),
            ),
        ]));
        // The label cap is a query-side bound: ingest stores what the sender
        // captured and drops nothing, so a long path cannot lose its own
        // pageview or the click the SDK stamped the same path on.
        assert_eq!(kept.len(), 2);
        assert_eq!(kept[0].event, "over");
        assert_eq!(kept[0].properties["$pathname"].as_str().unwrap(), over);
        assert_eq!(kept[1].properties["$pathname"].as_str().unwrap(), "/short");
    }

    #[test]
    fn an_event_name_past_the_label_cap_is_stored_unchanged() {
        let cap = turmeric_protocol::MAX_PATH_LABEL_BYTES;
        let long = "n".repeat(cap + 1);
        let kept = normalize_events(json!([
            named_event(UUID, &long, json!({})),
            named_event(
                "1f0d4a7e-6b1a-4e0e-9a55-2a5c8b1d9e12",
                &"n".repeat(cap),
                json!({}),
            ),
        ]));
        assert_eq!(kept.len(), 2);
        assert_eq!(kept[0].event, long);
        assert_eq!(kept[1].event.len(), cap);
    }

    #[test]
    fn a_multibyte_pathname_past_the_label_cap_in_bytes_is_stored_whole() {
        let cap = turmeric_protocol::MAX_PATH_LABEL_BYTES;
        // Under the cap in characters, over it in bytes. Nothing is cut, so no
        // character boundary is ever chosen.
        let path = format!("/{}/x", "é".repeat(cap - 3));
        assert_eq!(path.chars().count(), cap);
        assert!(path.len() > cap);
        let kept = normalize_events(one_event(json!({ "$pathname": path.clone() })));
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].properties["$pathname"].as_str().unwrap(), path);
    }
}

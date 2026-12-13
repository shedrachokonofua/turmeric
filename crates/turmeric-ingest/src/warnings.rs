//! Reusable after authentication and quota evaluation. No ClickHouse access.
use crate::handler::AppState;
use async_nats::header::{HeaderMap, NATS_MESSAGE_ID};
use axum::{
    http::{HeaderValue, StatusCode},
    response::{IntoResponse, Response},
};
use turmeric_protocol::{
    SubjectKind, ingest_subject,
    warnings::{IngestResponse, IngestionWarning, QUOTA_EXCEEDED, WarningReason},
};

/// Publish one decision and await its durable PubAck. Failure must prevent the
/// caller from returning success/429: return 503 so the original request retries.
pub async fn emit(state: &AppState, warning: &IngestionWarning) -> anyhow::Result<()> {
    anyhow::ensure!(warning.valid(), "invalid ingestion warning");
    let payload = serde_json::to_vec(warning)?;
    anyhow::ensure!(
        payload.len() <= state.max_payload,
        "warning exceeds NATS payload cap"
    );
    use tracing::Instrument as _;

    let js = &state.jetstream;
    let producer = turmeric_telemetry::nats::producer_span("warnings");
    async move {
        let mut headers = HeaderMap::new();
        let msg_id = warning.message_id();
        let msg_id_framing = "NATS/1.0\r\n\r\nNats-Msg-Id: \r\n".len() + msg_id.len();
        headers.insert(NATS_MESSAGE_ID, msg_id);
        let remaining = state
            .max_payload
            .saturating_sub(payload.len())
            .saturating_sub(msg_id_framing);
        turmeric_telemetry::nats::inject_headers_bounded(&mut headers, remaining);
        let result: anyhow::Result<()> = async {
            js.publish_with_headers(
                ingest_subject(&warning.project_id, SubjectKind::Warnings),
                headers,
                payload.into(),
            )
            .await
            .map_err(|err| anyhow::anyhow!("warning publish failed: {err:?}"))?
            .await
            .map_err(|err| anyhow::anyhow!("warning PubAck failed: {err:?}"))?;
            Ok(())
        }
        .await;
        if result.is_err() {
            tracing::Span::current().record("otel.status_code", "ERROR");
        }
        result
    }
    .instrument(producer)
    .await?;
    state
        .metrics
        .record_ingest_warning(&warning.project_id, warning.reason.as_str());
    Ok(())
}

/// Finish a degraded acceptance or quota rejection only after all warnings land.
/// Call after accepted data's PubAcks (if any). Both paths retry safely using
/// stable project/batch/channel/reason IDs; no payload or identity enters warnings.
pub async fn respond(
    state: &AppState,
    origins: &[String],
    origin: Option<&HeaderValue>,
    warnings: &[IngestionWarning],
    rejected: bool,
) -> Response {
    let mut reasons = Vec::with_capacity(warnings.len());
    for warning in warnings {
        if let Err(err) = emit(state, warning).await {
            tracing::warn!(error = %err, "warning emit failed");
            return crate::handler::finish(state, origins, origin, StatusCode::SERVICE_UNAVAILABLE);
        }
        reasons.push(warning.reason);
    }
    let status = if rejected {
        StatusCode::TOO_MANY_REQUESTS
    } else {
        StatusCode::OK
    };
    let body = if rejected {
        state.metrics.record_batch_rejected(QUOTA_EXCEEDED);
        IngestResponse::Rejected {
            error: QUOTA_EXCEEDED.into(),
            warnings: reasons,
        }
    } else {
        IngestResponse::Accepted {
            ok: true,
            warnings: reasons,
        }
    };
    let mut response = (status, axum::Json(body)).into_response();
    crate::handler::allow_origin(origins, origin, &mut response);
    response
}

/// Construct a record without giving callers any free-form metadata slot.
pub fn decision(
    project_id: String,
    batch_id: uuid::Uuid,
    ts: chrono::DateTime<chrono::Utc>,
    reason: WarningReason,
) -> IngestionWarning {
    IngestionWarning {
        project_id,
        batch_id,
        ts,
        channel: reason.channel(),
        reason,
    }
}

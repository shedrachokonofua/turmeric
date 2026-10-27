use turmeric_protocol::warnings::{
    IngestResponse, IngestionWarning, WarningChannel, WarningReason,
};

#[test]
fn warning_contract_rejects_payload_metadata_and_cross_channel_decisions() {
    let mut value = serde_json::json!({
        "project_id": "dev", "batch_id": "0f0d4a7e-6b1a-4e0e-9a55-2a5c8b1d9e11",
        "ts": "2026-10-27T12:00:00Z", "channel": "events", "reason": "events_rejected"
    });
    let mut record: IngestionWarning = serde_json::from_value(value.clone()).unwrap();
    assert!(record.valid());
    record.channel = WarningChannel::Network;
    assert!(!record.valid());
    record.channel = WarningChannel::Events;
    record.project_id = "dev.*".into();
    assert!(!record.valid());
    value["body"] = "secret".into();
    assert!(serde_json::from_value::<IngestionWarning>(value).is_err());
}

#[test]
fn response_additions_preserve_old_bodies_and_quota_vocabulary() {
    assert_eq!(
        serde_json::from_str::<IngestResponse>(r#"{"ok":true}"#).unwrap(),
        IngestResponse::Accepted {
            ok: true,
            warnings: vec![]
        }
    );
    assert_eq!(
        serde_json::to_value(IngestResponse::Accepted {
            ok: true,
            warnings: vec![]
        })
        .unwrap(),
        serde_json::json!({"ok":true})
    );
    assert_eq!(
        serde_json::from_str::<IngestResponse>(r#"{"error":"expired"}"#).unwrap(),
        IngestResponse::Rejected {
            error: "expired".into(),
            warnings: vec![]
        }
    );
    assert_eq!(
        serde_json::from_str::<IngestResponse>(
            r#"{"error":"quota_exceeded","warnings":["events_rejected"]}"#
        )
        .unwrap(),
        IngestResponse::Rejected {
            error: "quota_exceeded".into(),
            warnings: vec![WarningReason::EventsRejected]
        }
    );
}

//! Real ClickHouse exercises the combined counter/evidence snapshot.

#[path = "support.rs"]
mod support;
use chrono::{Days, Utc};
use clickhouse::Client;
use turmeric_protocol::usage::{Contribution, DayRange};
use turmeric_store::usage;
use uuid::Uuid;

async fn event(client: &Client, project: &str, id: Uuid, token: &str) {
    client.query("INSERT INTO turmeric.events (project_id, uuid, ts, expire_at) VALUES (?, toUUID(?), now64(3), now() + INTERVAL 1 DAY)")
        .bind(project).bind(id.to_string())
        .with_setting("insert_deduplication_token", format!("{project}:{token}"))
        .with_setting("deduplicate_blocks_in_dependent_materialized_views", "1")
        .execute().await.unwrap();
}

#[tokio::test]
async fn durable_evidence_tracks_only_included_contributions() {
    let url = match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(url) => url,
        Err(_) => {
            assert_ne!(
                std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref(),
                Ok("1")
            );
            eprintln!("skipping: TURMERIC_CLICKHOUSE_URL not set");
            return;
        }
    };
    let client = Client::default().with_url(url);
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&client, &control).await.unwrap();
    let project = format!("evidence-{}", Uuid::new_v4());
    let local = Uuid::new_v4();
    let absent = Uuid::new_v4();
    let candidates = [
        Contribution::Event(local),
        Contribution::Event(absent),
        Contribution::Replay("chunk-owner".into()),
    ];
    let range = DayRange::today(Utc::now()).unwrap();
    let before = usage::read_evidence(&client, &project, range, &candidates)
        .await
        .unwrap();
    assert_eq!(before.usage.events, 0);
    assert!(before.visible.is_empty());
    event(&client, &project, Uuid::new_v4(), "replica").await;
    let unrelated = usage::read_evidence(&client, &project, range, &candidates)
        .await
        .unwrap();
    assert_eq!(unrelated.usage.events, 1);
    assert!(unrelated.visible.is_empty());
    event(&client, &project, local, "local").await;
    event(&client, &project, local, "local").await;
    let partial = usage::read_evidence(&client, &project, range, &candidates)
        .await
        .unwrap();
    assert_eq!(partial.usage.events, 2);
    assert_eq!(partial.visible.len(), 1);
    assert_eq!(partial.visible[0].contribution, Contribution::Event(local));
    assert_eq!(partial.visible[0].usage.events, 1);

    // The former literal array exceeded even the default ClickHouse SQL
    // size limit. Constrain it further to catch growth at smaller volumes.
    let mut many: Vec<_> = (0..25_000)
        .map(|_| Contribution::Network(Uuid::new_v4()))
        .collect();
    many.extend([Contribution::Event(local), Contribution::Event(local)]);
    let limited = client.clone().with_setting("max_query_size", "4096");
    let large = usage::read_evidence(&limited, &project, range, &many)
        .await
        .unwrap();
    assert_eq!(large.usage, partial.usage);
    assert_eq!(large.visible.len(), 1);
    assert_eq!(large.visible[0].contribution, Contribution::Event(local));
    let totals = usage::read_evidence(&limited, &project, range, &[])
        .await
        .unwrap();
    assert_eq!(totals.usage, large.usage);
    assert!(totals.visible.is_empty());

    // One chunk owns 10 ciphertext bytes and 20 asset bytes, not just ciphertext.
    client.query("INSERT INTO turmeric.replay_index (project_id, object_key, first_ts, last_ts, bytes, bytes_stored, expire_at) VALUES (?, 'chunk-owner', now64(3), now64(3), 10, 30, now() + INTERVAL 1 DAY)")
        .bind(&project).execute().await.unwrap();
    let replay = usage::read_evidence(&client, &project, range, &candidates)
        .await
        .unwrap();
    assert_eq!(replay.usage.replay_bytes_stored, 30);
    assert_eq!(
        replay
            .visible
            .iter()
            .find(|v| matches!(v.contribution, Contribution::Replay(_)))
            .unwrap()
            .usage
            .replay_bytes_stored,
        30
    );

    // Evidence reports visible amounts, not a boolean for an entire reservation.
    let network = Uuid::new_v4();
    client.query("INSERT INTO turmeric.usage_daily (project_id, day, contribution, network_body_bytes) VALUES (?, today(), ?, 3)")
        .bind(&project).bind(Contribution::Network(network).key()).execute().await.unwrap();
    let amount = usage::read_evidence(&client, &project, range, &[Contribution::Network(network)])
        .await
        .unwrap();
    assert_eq!(amount.usage.network_body_bytes, 3);
    assert_eq!(amount.visible[0].usage.network_body_bytes, 3);
    assert_eq!(
        10_u64.saturating_sub(amount.visible[0].usage.network_body_bytes),
        7
    );

    client
        .query("OPTIMIZE TABLE turmeric.usage_daily FINAL")
        .execute()
        .await
        .unwrap();
    let merged = usage::read_evidence(&client, &project, range, &candidates)
        .await
        .unwrap();
    assert_eq!(merged.usage.events, 2);
    assert_eq!(merged.visible.len(), 2);

    // A racing insert is either in both totals and evidence, or neither.
    for _ in 0..16 {
        let id = Uuid::new_v4();
        let candidate = [Contribution::Event(id)];
        let token = id.to_string();
        let (snapshot, ()) = tokio::join!(
            usage::read_evidence(&client, &project, range, &candidate),
            event(&client, &project, id, &token),
        );
        let snapshot = snapshot.unwrap();
        let after = usage::read_evidence(&client, &project, range, &candidate)
            .await
            .unwrap();
        assert_eq!(after.visible.len(), 1);
        assert_eq!(
            snapshot.usage.events + u64::from(snapshot.visible.is_empty()),
            after.usage.events
        );
    }

    // Removing sources cannot remove persisted evidence. Anonymous historical
    // or independently inserted counters must not impersonate a local identity.
    client
        .query(
            "ALTER TABLE turmeric.events DELETE WHERE project_id = ? SETTINGS mutations_sync = 1",
        )
        .bind(&project)
        .execute()
        .await
        .unwrap();
    client
        .query("INSERT INTO turmeric.usage_daily (project_id, day, events) VALUES (?, today(), 7)")
        .bind(&project)
        .execute()
        .await
        .unwrap();
    let retained = usage::read_evidence(&client, &project, range, &candidates)
        .await
        .unwrap();
    assert_eq!(retained.usage.events, 25);
    assert_eq!(
        retained
            .visible
            .iter()
            .find(|v| v.contribution == Contribution::Event(local))
            .unwrap()
            .usage
            .events,
        1
    );
    let tomorrow = range.end.checked_add_days(Days::new(1)).unwrap();
    let outside = usage::read_evidence(
        &client,
        &project,
        DayRange {
            start: range.end,
            end: tomorrow,
        },
        &candidates,
    )
    .await
    .unwrap();
    assert!(outside.visible.is_empty());
    assert_eq!(outside.usage.events, 0);
    println!(
        "evidence: absent, unrelated replica, partial publication, dedup retry, replay ownership, 16 concurrent inserts, retained evidence and day isolation passed"
    );
}

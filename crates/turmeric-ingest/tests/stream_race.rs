//! Concurrent `ensure_stream` callers against a missing stream. Each replica
//! starts this way, so every caller must succeed and exactly one stream must
//! exist afterwards. This file is its own test binary: it deletes the shared
//! stream, so it must not run alongside the publish tests.
//!
//! Without `TURMERIC_NATS_URL` this prints a skip notice and returns. With
//! `TURMERIC_REQUIRE_SERVICES=1` it panics instead.

use std::time::Duration;

use async_nats::jetstream;
use turmeric_ingest::stream::{self, StreamSettings};

async fn connect() -> Option<async_nats::Client> {
    match std::env::var("TURMERIC_NATS_URL") {
        Ok(url) => Some(async_nats::connect(url).await.expect("connects to NATS")),
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("TURMERIC_NATS_URL must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => {
            eprintln!("skipping: TURMERIC_NATS_URL not set");
            None
        }
    }
}

const CALLERS: usize = 8;
const ROUNDS: usize = 25;

fn settings_for(index: usize) -> StreamSettings {
    StreamSettings {
        replicas: 1,
        duplicate_window: Duration::from_secs(86_400 + index as u64),
        max_age: Duration::from_secs(259_200),
    }
}

#[tokio::test]
async fn concurrent_callers_on_a_missing_stream_all_succeed_and_leave_one_stream() {
    let Some(client) = connect().await else {
        return;
    };
    let js = jetstream::new(client);
    for round in 0..ROUNDS {
        if js.get_stream(turmeric_protocol::STREAM_NAME).await.is_ok() {
            js.delete_stream(turmeric_protocol::STREAM_NAME)
                .await
                .expect("clearing the stream");
        }

        let mut clients = Vec::new();
        for _ in 0..CALLERS {
            let url = std::env::var("TURMERIC_NATS_URL").expect("url");
            let client = async_nats::connect(url).await.expect("connect");
            clients.push(jetstream::new(client));
        }
        let callers = clients
            .into_iter()
            .enumerate()
            .map(
                |(index, js)| async move { stream::ensure_stream(&js, &settings_for(index)).await },
            );
        let results = futures_util::future::join_all(callers).await;
        for (index, result) in results.iter().enumerate() {
            assert!(
                result.is_ok(),
                "round {round} caller {index} failed: {result:?}"
            );
        }
    }

    let info = js
        .get_stream(turmeric_protocol::STREAM_NAME)
        .await
        .expect("stream exists after the race");
    assert_eq!(
        info.cached_info().config.name,
        turmeric_protocol::STREAM_NAME
    );
}

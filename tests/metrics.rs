//! The `metrics` feature records the messaging instruments through the `metrics` facade.
#![cfg(feature = "metrics")]

mod common;

use std::{collections::HashMap, time::Duration};

use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
use pg_boss::{HandlerError, JobState, QueueOptions, SendOptions, WorkOptions};
use serde_json::Value;

fn recorder() -> Snapshotter {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    recorder.install().expect("one recorder per test binary");
    snapshotter
}

/// Every metric recorded so far, by name: counters summed, other kinds counted as present.
fn snapshot(snapshotter: &Snapshotter) -> HashMap<String, u64> {
    snapshotter.snapshot().into_vec().into_iter().fold(
        HashMap::new(),
        |mut metrics, (key, .., value)| {
            let count = match value {
                DebugValue::Counter(count) => count,
                _ => 1,
            };
            *metrics.entry(key.key().name().to_string()).or_default() += count;
            metrics
        },
    )
}

#[tokio::test]
async fn records_sends_consumption_processing_and_settles() {
    let snapshotter = recorder();
    let boss = common::fresh_boss("metrics_flow").await;
    boss.create_queue("q", QueueOptions::default())
        .await
        .unwrap();
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    boss.work("q", WorkOptions::default(), |_| async {
        Ok::<Value, HandlerError>(Value::Null)
    })
    .await
    .unwrap();
    let done = common::eventually(Duration::from_secs(5), || async {
        boss.get_job_by_id("q", id)
            .await
            .unwrap()
            .is_some_and(|job| job.state() == JobState::Completed)
    })
    .await;
    assert!(done);
    boss.stop().await.unwrap();

    let metrics = snapshot(&snapshotter);
    assert_eq!(
        metrics.get("messaging.client.sent.messages"),
        Some(&1),
        "{metrics:?}"
    );
    assert_eq!(
        metrics.get("messaging.client.consumed.messages"),
        Some(&1),
        "{metrics:?}"
    );
    assert!(
        metrics.contains_key("messaging.process.duration"),
        "{metrics:?}"
    );
    assert!(
        metrics.contains_key("messaging.client.operation.duration"),
        "{metrics:?}"
    );
}

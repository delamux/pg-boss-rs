//! A worker's rate limit caps how many jobs it starts per period.

mod common;

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use pg_boss::{QueueOptions, RateLimit, SendOptions, WorkOptions};
use serde_json::{Value, json};

#[tokio::test]
async fn a_rate_limited_worker_starts_no_more_than_its_allowance() {
    let boss = common::fresh_boss("rl_cap").await;
    boss.create_queue("q", QueueOptions::default())
        .await
        .unwrap();
    boss.insert(
        "q",
        (0..40).map(|n| {
            (
                Some(json!({ "n": n })),
                SendOptions::default(),
            )
        }),
    )
    .await
    .unwrap();

    let started = Arc::new(AtomicUsize::new(0));
    let counter = started.clone();
    let options = WorkOptions::builder()
        .batch_size(10)
        .local_concurrency(2)
        .polling_interval(Duration::from_millis(500))
        .rate_limit(RateLimit::new(4, Duration::from_secs(1)).unwrap())
        .build()
        .unwrap();
    boss.work("q", options, move |jobs| {
        let counter = counter.clone();
        async move {
            counter.fetch_add(jobs.len(), Ordering::SeqCst);
            Ok::<Value, pg_boss::HandlerError>(Value::Null)
        }
    })
    .await
    .unwrap();

    tokio::time::sleep(Duration::from_millis(2_500)).await;
    let count = started.load(Ordering::SeqCst);
    // A full bucket of 4, then 4 a second: about 14 in 2.5s, never the whole backlog.
    assert!(
        count >= 4,
        "the worker made progress: {count}"
    );
    assert!(count <= 16, "the limit held: {count}");
    boss.stop().await.unwrap();
}

#[test]
fn a_rate_limit_needs_jobs_and_a_period() {
    assert!(RateLimit::new(0, Duration::from_secs(1)).is_err());
    assert!(RateLimit::new(1, Duration::ZERO).is_err());
}

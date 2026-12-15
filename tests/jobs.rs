mod common;

use std::time::Duration;

use pg_boss::{
    Error, FetchOptions, JobState, QueueOptions, QueuePolicy, SendOptions, StartAfter, Timestamp,
};
use serde_json::json;

fn standard() -> QueueOptions {
    QueueOptions::builder().build().unwrap()
}

fn one() -> FetchOptions {
    FetchOptions::default()
}

#[tokio::test]
async fn sends_fetches_and_completes_a_job() {
    let boss = common::boss_with_queue_options("jobs_lifecycle", standard()).await;
    let id = boss
        .send(
            "q",
            json!({"to": "a@b.c"}),
            SendOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    let fetched = boss.fetch("q", one()).await.unwrap();
    assert_eq!(fetched.len(), 1);
    assert_eq!(fetched[0].id(), id);
    assert_eq!(
        fetched[0].data(),
        &json!({"to": "a@b.c"})
    );
    assert!(boss.fetch("q", one()).await.unwrap().is_empty());

    let response = boss
        .complete("q", &[id], json!({"sent": true}))
        .await
        .unwrap();
    assert_eq!(response.affected, 1);
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Completed);
    assert_eq!(
        job.output(),
        Some(&json!({"sent": true}))
    );
    assert!(job.completed_on().is_some());
}

#[tokio::test]
async fn sending_to_a_missing_queue_fails() {
    let boss = common::fresh_boss("jobs_missing_queue").await;
    assert!(matches!(
        boss.send("nope", None, SendOptions::default()).await,
        Err(Error::QueueNotFound(name)) if name == "nope"
    ));
}

#[tokio::test]
async fn sending_with_a_missing_dead_letter_queue_names_it() {
    let boss = common::boss_with_queue_options("jobs_missing_dlq", standard()).await;
    let options = SendOptions::builder().dead_letter("ghost").build().unwrap();
    assert!(matches!(
        boss.send("q", None, options).await,
        Err(Error::QueueNotFound(name)) if name == "ghost"
    ));
}

#[tokio::test]
async fn jobs_take_their_defaults_from_the_queue() {
    let options = QueueOptions::builder()
        .retry_limit(5)
        .expire_in(Duration::from_secs(42))
        .build()
        .unwrap();
    let boss = common::boss_with_queue_options("jobs_inherit", options).await;
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.retry_limit(), 5);
    assert_eq!(
        job.job().expire_in(),
        Duration::from_secs(42)
    );
    assert_eq!(
        job.job().data(),
        &serde_json::Value::Null
    );
    assert_eq!(
        job.policy(),
        Some(QueuePolicy::Standard)
    );
}

#[tokio::test]
async fn fetches_by_priority_and_batch_size() {
    let boss = common::boss_with_queue_options("jobs_priority", standard()).await;
    for priority in [1, 5, 3] {
        let options = SendOptions::builder().priority(priority).build().unwrap();
        boss.send("q", json!({"p": priority}), options)
            .await
            .unwrap();
    }
    let batch = FetchOptions::builder().batch_size(2).build().unwrap();
    let fetched = boss.fetch("q", batch).await.unwrap();
    let priorities: Vec<_> = fetched.iter().map(|job| job.data()["p"].clone()).collect();
    assert_eq!(priorities, [json!(5), json!(3)]);
}

#[tokio::test]
async fn delayed_jobs_wait_unless_start_after_is_ignored() {
    let boss = common::boss_with_queue_options("jobs_delayed", standard()).await;
    boss.send_after(
        "q",
        None,
        SendOptions::default(),
        StartAfter::Delay(Duration::from_secs(60)),
    )
    .await
    .unwrap();
    assert!(boss.fetch("q", one()).await.unwrap().is_empty());
    let ignore = FetchOptions::builder()
        .ignore_start_after(true)
        .build()
        .unwrap();
    assert_eq!(
        boss.fetch("q", ignore).await.unwrap().len(),
        1
    );
}

#[tokio::test]
async fn start_after_accepts_an_instant() {
    let boss = common::boss_with_queue_options("jobs_start_at", standard()).await;
    let at = Timestamp::now()
        .checked_add(Duration::from_secs(3600))
        .unwrap();
    let id = boss
        .send_after(
            "q",
            None,
            SendOptions::default(),
            StartAfter::At(at),
        )
        .await
        .unwrap()
        .unwrap();
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(
        job.start_after().as_unix_micros(),
        at.as_unix_micros()
    );
}

#[tokio::test]
async fn failing_retries_then_fails_and_wraps_the_output() {
    let options = QueueOptions::builder().retry_limit(1).build().unwrap();
    let boss = common::boss_with_queue_options("jobs_fail", options).await;
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();

    boss.fetch("q", one()).await.unwrap();
    boss.fail("q", &[id], json!("boom")).await.unwrap();
    let retried = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(retried.state(), JobState::Retry);

    let again = boss.fetch("q", one()).await.unwrap();
    assert_eq!(again[0].retry_count(), 1);
    boss.fail("q", &[id], json!("boom")).await.unwrap();
    let failed = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(failed.state(), JobState::Failed);
    assert_eq!(
        failed.output(),
        Some(&json!({"value": "boom"}))
    );
}

#[tokio::test]
async fn a_failed_job_moves_to_its_dead_letter_queue() {
    let boss = common::fresh_boss("jobs_dead_letter").await;
    boss.create_queue("dlq", standard()).await.unwrap();
    let options = QueueOptions::builder()
        .retry_limit(0)
        .dead_letter("dlq")
        .build()
        .unwrap();
    boss.create_queue("q", options).await.unwrap();
    let id = boss
        .send(
            "q",
            json!({"n": 1}),
            SendOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    boss.fetch("q", one()).await.unwrap();
    boss.fail("q", &[id], None).await.unwrap();

    let moved = boss.fetch_details("dlq", one()).await.unwrap();
    assert_eq!(moved.len(), 1);
    assert_eq!(moved[0].job().data(), &json!({"n": 1}));
    let source = moved[0].source().unwrap();
    assert_eq!(source.id(), id);
    assert_eq!(source.name(), "q");
}

#[tokio::test]
async fn cancels_and_resumes_a_job() {
    let boss = common::boss_with_queue_options("jobs_cancel", standard()).await;
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        boss.cancel("q", &[id]).await.unwrap().affected,
        1
    );
    assert!(boss.fetch("q", one()).await.unwrap().is_empty());
    assert_eq!(
        boss.resume("q", &[id]).await.unwrap().affected,
        1
    );
    assert_eq!(
        boss.fetch("q", one()).await.unwrap().len(),
        1
    );
}

#[tokio::test]
async fn retries_a_failed_job() {
    let options = QueueOptions::builder().retry_limit(0).build().unwrap();
    let boss = common::boss_with_queue_options("jobs_retry", options).await;
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    boss.fetch("q", one()).await.unwrap();
    boss.fail("q", &[id], None).await.unwrap();
    assert_eq!(
        boss.retry("q", &[id]).await.unwrap().affected,
        1
    );
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Retry);
    assert_eq!(job.retry_limit(), 1);
}

#[tokio::test]
async fn deletes_a_job() {
    let boss = common::boss_with_queue_options("jobs_delete", standard()).await;
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    let response = boss.delete_job("q", &[id]).await.unwrap();
    assert_eq!(
        (response.requested, response.affected),
        (1, 1)
    );
    assert!(boss.get_job_by_id("q", id).await.unwrap().is_none());
}

#[tokio::test]
async fn short_policy_keeps_one_queued_job_per_key() {
    let options = QueueOptions::builder()
        .policy(QueuePolicy::Short)
        .build()
        .unwrap();
    let boss = common::boss_with_queue_options("jobs_short", options).await;
    let keyed = || SendOptions::builder().singleton_key("k").build().unwrap();
    assert!(boss.send("q", None, keyed()).await.unwrap().is_some());
    assert!(boss.send("q", None, keyed()).await.unwrap().is_none());
}

#[tokio::test]
async fn singleton_policy_runs_one_job_per_key_at_a_time() {
    let options = QueueOptions::builder()
        .policy(QueuePolicy::Singleton)
        .build()
        .unwrap();
    let boss = common::boss_with_queue_options("jobs_singleton", options).await;
    let keyed = || SendOptions::builder().singleton_key("k").build().unwrap();
    boss.send("q", None, keyed()).await.unwrap();
    boss.send("q", None, keyed()).await.unwrap();
    let batch = FetchOptions::builder().batch_size(5).build().unwrap();
    assert_eq!(
        boss.fetch("q", batch.clone()).await.unwrap().len(),
        1
    );
    assert!(boss.fetch("q", batch).await.unwrap().is_empty());
}

#[tokio::test]
async fn key_strict_fifo_requires_a_singleton_key() {
    let options = QueueOptions::builder()
        .policy(QueuePolicy::KeyStrictFifo)
        .build()
        .unwrap();
    let boss = common::boss_with_queue_options("jobs_fifo_key", options).await;
    assert!(matches!(
        boss.send("q", None, SendOptions::default()).await,
        Err(Error::InvalidOption {
            option: "singleton_key",
            ..
        })
    ));
}

#[tokio::test]
async fn throttling_accepts_one_job_per_slot() {
    let boss = common::boss_with_queue_options("jobs_throttle", standard()).await;
    let slot = Duration::from_secs(60);
    let first = boss
        .send_throttled(
            "q",
            None,
            SendOptions::default(),
            slot,
            None,
        )
        .await
        .unwrap();
    let second = boss
        .send_throttled(
            "q",
            None,
            SendOptions::default(),
            slot,
            None,
        )
        .await
        .unwrap();
    assert!(first.is_some());
    assert!(second.is_none());
}

#[tokio::test]
async fn debouncing_queues_the_refused_job_for_the_next_slot() {
    let boss = common::boss_with_queue_options("jobs_debounce", standard()).await;
    let slot = Duration::from_secs(60);
    boss.send_debounced(
        "q",
        None,
        SendOptions::default(),
        slot,
        None,
    )
    .await
    .unwrap();
    let next = boss
        .send_debounced(
            "q",
            None,
            SendOptions::default(),
            slot,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    let job = boss.get_job_by_id("q", next).await.unwrap().unwrap();
    assert!(job.start_after() > Timestamp::now());
    assert!(
        boss.send_debounced(
            "q",
            None,
            SendOptions::default(),
            slot,
            None
        )
        .await
        .unwrap()
        .is_none()
    );
}

#[tokio::test]
async fn inserts_many_jobs_at_once() {
    let boss = common::boss_with_queue_options("jobs_insert", standard()).await;
    let jobs = (0..3).map(|n| {
        (
            Some(json!({"n": n})),
            SendOptions::default(),
        )
    });
    assert_eq!(
        boss.insert("q", jobs).await.unwrap().len(),
        3
    );
    let batch = FetchOptions::builder().batch_size(10).build().unwrap();
    assert_eq!(
        boss.fetch("q", batch).await.unwrap().len(),
        3
    );
}

#[tokio::test]
async fn a_paused_queue_hands_out_no_jobs() {
    let boss = common::boss_with_queue_options("jobs_paused", standard()).await;
    boss.send("q", None, SendOptions::default()).await.unwrap();
    boss.pause_queue("q").await.unwrap();
    assert!(boss.fetch("q", one()).await.unwrap().is_empty());
    boss.resume_queue("q").await.unwrap();
    assert_eq!(
        boss.fetch("q", one()).await.unwrap().len(),
        1
    );
}

#[tokio::test]
async fn partitioned_queues_work_the_same() {
    let options = QueueOptions::builder().partition(true).build().unwrap();
    let boss = common::boss_with_queue_options("jobs_partitioned", options).await;
    let id = boss
        .send("q", json!(1), SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        boss.fetch("q", one()).await.unwrap()[0].id(),
        id
    );
    assert_eq!(
        boss.complete("q", &[id], None).await.unwrap().affected,
        1
    );
    boss.delete_queue("q").await.unwrap();
    assert!(matches!(
        boss.send("q", None, SendOptions::default()).await,
        Err(Error::QueueNotFound(_))
    ));
}

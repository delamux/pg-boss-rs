//! Handlers that fail jobs for good: a `Permanent` error skips the retries a job has left.

mod common;

use std::time::Duration;

use pg_boss::{
    FetchOptions, HandlerError, JobId, JobState, Permanent, PgBoss, QueueOptions, SendOptions,
    TypedJob, WorkOptions,
};
use serde::Deserialize;
use serde_json::{Value, json};

const PATIENCE: Duration = Duration::from_secs(5);

async fn boss_with_retrying_queue(schema: &str) -> PgBoss {
    let boss = common::fresh_boss(schema).await;
    boss.create_queue("dlq", QueueOptions::default())
        .await
        .unwrap();
    let options = QueueOptions::builder()
        .retry_limit(3)
        .dead_letter("dlq")
        .build()
        .unwrap();
    boss.create_queue("q", options).await.unwrap();
    boss
}

async fn send(boss: &PgBoss) -> JobId {
    boss.send(
        "q",
        json!({"n": 1}),
        SendOptions::default(),
    )
    .await
    .unwrap()
    .unwrap()
}

async fn failed(boss: &PgBoss, id: JobId) -> bool {
    common::eventually(PATIENCE, || async {
        boss.get_job_by_id("q", id)
            .await
            .unwrap()
            .is_some_and(|job| job.state() == JobState::Failed)
    })
    .await
}

#[tokio::test]
async fn a_permanent_error_fails_the_job_without_spending_its_retries() {
    let boss = boss_with_retrying_queue("permanent_no_retry").await;
    let id = send(&boss).await;
    boss.work(
        "q",
        WorkOptions::default(),
        |_jobs| async { Err::<Value, HandlerError>(Permanent::new("card declined").into()) },
    )
    .await
    .unwrap();
    assert!(failed(&boss, id).await);
    boss.stop().await.unwrap();
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.job().retry_count(), 0);
    assert_eq!(
        job.output().unwrap()["message"],
        json!("card declined")
    );
    let dead = boss.fetch("dlq", FetchOptions::default()).await.unwrap();
    assert_eq!(dead.len(), 1);
}

#[tokio::test]
async fn an_ordinary_error_still_retries() {
    let boss = boss_with_retrying_queue("permanent_ordinary").await;
    let id = send(&boss).await;
    boss.work(
        "q",
        WorkOptions::default(),
        |_jobs| async { Err::<Value, HandlerError>("timeout".into()) },
    )
    .await
    .unwrap();
    let retried = common::eventually(PATIENCE, || async {
        boss.get_job_by_id("q", id)
            .await
            .unwrap()
            .is_some_and(|job| job.job().retry_count() > 0)
    })
    .await;
    assert!(retried);
    boss.stop().await.unwrap();
}

#[derive(Debug, Deserialize)]
struct Payment {
    n: u32,
}

#[tokio::test]
async fn a_typed_worker_fails_jobs_for_good_on_a_permanent_error() {
    let boss = boss_with_retrying_queue("permanent_typed").await;
    let id = send(&boss).await;
    boss.queue::<Payment>("q")
        .unwrap()
        .work(
            WorkOptions::default(),
            |jobs: Vec<TypedJob<Payment>>| async move {
                Err::<(), HandlerError>(
                    Permanent::new(format!(
                        "payment {} declined",
                        jobs[0].data().n
                    ))
                    .into(),
                )
            },
        )
        .await
        .unwrap();
    assert!(failed(&boss, id).await);
    boss.stop().await.unwrap();
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.job().retry_count(), 0);
    assert_eq!(
        job.output().unwrap()["message"],
        json!("payment 1 declined")
    );
}

//! Handlers that report a service as unavailable: the jobs wait and run again without spending a
//! retry, still bounded by their retention.

mod common;

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use pg_boss::{
    HandlerError, JobDetails, JobId, JobResult, JobState, PgBoss, QueueOptions, SendOptions,
    Timestamp, TypedJob, Unavailable, WorkOptions,
};
use serde::Deserialize;
use serde_json::{Value, json};

const PATIENCE: Duration = Duration::from_secs(10);
const AN_HOUR: Duration = Duration::from_secs(3600);
const TEN_MINUTES: Duration = Duration::from_secs(600);
const SLACK: Duration = Duration::from_secs(30);

async fn boss_with_queue(schema: &str, options: QueueOptions) -> PgBoss {
    let boss = common::fresh_boss(schema).await;
    boss.create_queue("q", options).await.unwrap();
    boss
}

fn one_retry() -> QueueOptions {
    QueueOptions::builder().retry_limit(1).build().unwrap()
}

fn quick_polling() -> WorkOptions {
    WorkOptions::builder()
        .polling_interval(Duration::from_millis(500))
        .build()
        .unwrap()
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

async fn details(boss: &PgBoss, id: JobId) -> JobDetails {
    boss.get_job_by_id("q", id).await.unwrap().unwrap()
}

async fn reaches(boss: &PgBoss, id: JobId, state: JobState) -> bool {
    common::eventually(PATIENCE, || async {
        boss.get_job_by_id("q", id)
            .await
            .unwrap()
            .is_some_and(|job| job.state() == state)
    })
    .await
}

async fn postponed_once(boss: &PgBoss, error: fn() -> Unavailable) -> JobId {
    let id = send(boss).await;
    boss.work(
        "q",
        quick_polling(),
        move |_jobs| async move { Err::<Value, HandlerError>(error().into()) },
    )
    .await
    .unwrap();
    assert!(reaches(boss, id, JobState::Retry).await);
    boss.stop().await.unwrap();
    assert_eq!(
        details(boss, id).await.started_on(),
        None
    );
    id
}

fn waits_about(details: &JobDetails, delay: Duration) -> bool {
    let start_after = details.start_after();
    let earliest = Timestamp::now().saturating_add(delay).saturating_sub(SLACK);
    let latest = Timestamp::now().saturating_add(delay).saturating_add(SLACK);
    start_after >= earliest && start_after <= latest
}

#[tokio::test]
async fn an_unavailable_service_does_not_spend_the_jobs_retries() {
    let boss = boss_with_queue("unavailable_no_retry", one_retry()).await;
    let id = send(&boss).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    boss.work("q", quick_polling(), move |_jobs| {
        let call = counted.fetch_add(1, Ordering::SeqCst);
        async move {
            if call < 3 {
                return Err::<Value, HandlerError>(
                    Unavailable::new("resend is down")
                        .retry_after(Duration::ZERO)
                        .into(),
                );
            }
            Ok(Value::Null)
        }
    })
    .await
    .unwrap();
    assert!(reaches(&boss, id, JobState::Completed).await);
    boss.stop().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    assert_eq!(
        details(&boss, id).await.job().retry_count(),
        0
    );
}

#[tokio::test]
async fn an_unavailable_job_waits_as_long_as_the_error_asks() {
    let boss = boss_with_queue("unavailable_retry_after", one_retry()).await;
    let id = postponed_once(&boss, || {
        Unavailable::new("rate limited").retry_after(AN_HOUR)
    })
    .await;
    let job = details(&boss, id).await;
    assert!(
        waits_about(&job, AN_HOUR),
        "{}",
        job.start_after()
    );
    assert_eq!(job.job().retry_count(), 0);
    assert_eq!(
        job.output().unwrap()["message"],
        json!("rate limited")
    );
}

#[tokio::test]
async fn without_a_delay_of_its_own_it_waits_the_queues_retry_delay() {
    let options = QueueOptions::builder()
        .retry_limit(1)
        .retry_delay(TEN_MINUTES)
        .build()
        .unwrap();
    let boss = boss_with_queue("unavailable_queue_delay", options).await;
    let id = postponed_once(&boss, || {
        Unavailable::new("resend is down")
    })
    .await;
    let job = details(&boss, id).await;
    assert!(
        waits_about(&job, TEN_MINUTES),
        "{}",
        job.start_after()
    );
}

#[tokio::test]
async fn waiting_does_not_move_the_jobs_expiry() {
    let boss = boss_with_queue("unavailable_keeps_expiry", one_retry()).await;
    let id = send(&boss).await;
    let sent = details(&boss, id).await.keep_until();
    boss.work("q", quick_polling(), |_jobs| async {
        Err::<Value, HandlerError>(
            Unavailable::new("out of credit")
                .retry_after(AN_HOUR)
                .into(),
        )
    })
    .await
    .unwrap();
    assert!(reaches(&boss, id, JobState::Retry).await);
    boss.stop().await.unwrap();
    assert_eq!(
        details(&boss, id).await.keep_until(),
        sent
    );
}

#[derive(Debug, Deserialize)]
struct Email {
    n: u32,
}

#[tokio::test]
async fn a_typed_worker_postpones_jobs_on_an_unavailable_error() {
    let boss = boss_with_queue("unavailable_typed", one_retry()).await;
    let id = send(&boss).await;
    boss.queue::<Email>("q")
        .unwrap()
        .work(
            quick_polling(),
            |jobs: Vec<TypedJob<Email>>| async move {
                Err::<(), HandlerError>(
                    Unavailable::new(format!(
                        "email {} not sent",
                        jobs[0].data().n
                    ))
                    .retry_after(AN_HOUR)
                    .into(),
                )
            },
        )
        .await
        .unwrap();
    assert!(reaches(&boss, id, JobState::Retry).await);
    boss.stop().await.unwrap();
    let job = details(&boss, id).await;
    assert!(
        waits_about(&job, AN_HOUR),
        "{}",
        job.start_after()
    );
    assert_eq!(job.job().retry_count(), 0);
}

#[tokio::test]
async fn a_blocking_worker_postpones_jobs_on_an_unavailable_error() {
    let boss = boss_with_queue("unavailable_blocking", one_retry()).await;
    let id = send(&boss).await;
    boss.work_blocking("q", quick_polling(), |_jobs| {
        Err(Unavailable::new("out of credit")
            .retry_after(AN_HOUR)
            .into())
    })
    .await
    .unwrap();
    assert!(reaches(&boss, id, JobState::Retry).await);
    boss.stop().await.unwrap();
    let job = details(&boss, id).await;
    assert!(
        waits_about(&job, AN_HOUR),
        "{}",
        job.start_after()
    );
    assert_eq!(job.started_on(), None);
}

fn batches_of_two() -> WorkOptions {
    WorkOptions::builder()
        .batch_size(2)
        .polling_interval(Duration::from_millis(500))
        .build()
        .unwrap()
}

async fn send_data(boss: &PgBoss, data: Value) -> JobId {
    boss.send("q", data, SendOptions::default())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn a_per_job_handler_postpones_one_job_and_completes_another() {
    let boss = boss_with_queue("unavailable_per_job", one_retry()).await;
    let waiting = send_data(&boss, json!({"n": 0})).await;
    let done = send_data(&boss, json!({"n": 1})).await;
    boss.work_per_job(
        "q",
        batches_of_two(),
        |jobs| async move {
            Ok(jobs
                .iter()
                .map(|job| match job.data()["n"].as_i64() {
                    Some(0) => JobResult::postponed(
                        job.id(),
                        json!({"message": "out of credit"}),
                        Some(AN_HOUR),
                    ),
                    _ => JobResult::completed(job.id(), None),
                })
                .collect())
        },
    )
    .await
    .unwrap();
    assert!(reaches(&boss, done, JobState::Completed).await);
    assert!(reaches(&boss, waiting, JobState::Retry).await);
    boss.stop().await.unwrap();
    let job = details(&boss, waiting).await;
    assert!(
        waits_about(&job, AN_HOUR),
        "{}",
        job.start_after()
    );
    assert_eq!(job.started_on(), None);
    assert_eq!(
        job.output().unwrap()["message"],
        json!("out of credit")
    );
}

#[tokio::test]
async fn a_typed_worker_postpones_its_jobs_and_fails_those_it_cannot_read() {
    let boss = boss_with_queue("unavailable_typed_rejects", one_retry()).await;
    let readable = send_data(&boss, json!({"n": 1})).await;
    let unreadable = send_data(&boss, json!({"n": "one"})).await;
    boss.queue::<Email>("q")
        .unwrap()
        .work(
            batches_of_two(),
            |_jobs: Vec<TypedJob<Email>>| async move {
                Err::<(), HandlerError>(
                    Unavailable::new("resend is down")
                        .retry_after(AN_HOUR)
                        .into(),
                )
            },
        )
        .await
        .unwrap();
    assert!(reaches(&boss, readable, JobState::Retry).await);
    assert!(reaches(&boss, unreadable, JobState::Retry).await);
    boss.stop().await.unwrap();
    assert_eq!(
        details(&boss, readable).await.started_on(),
        None
    );
    let rejected = details(&boss, unreadable).await;
    assert!(rejected.started_on().is_some());
    assert_eq!(
        rejected.output().unwrap()["name"],
        json!("PayloadError")
    );
}

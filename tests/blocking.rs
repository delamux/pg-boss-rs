//! CPU-bound handlers: synchronous handlers that run on the blocking pool, off the async workers.

mod common;

use std::{sync::mpsc, time::Duration};

use pg_boss::{HandlerError, JobId, JobState, PgBoss, QueueOptions, SendOptions, WorkOptions};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const PATIENCE: Duration = Duration::from_secs(5);

#[derive(Debug, Serialize, Deserialize)]
struct Digits {
    n: u64,
}

async fn boss_with_job(schema: &str) -> (PgBoss, JobId) {
    let boss = common::fresh_boss(schema).await;
    let options = QueueOptions::builder()
        .retry_limit(1)
        .retry_delay(Duration::from_secs(60))
        .build()
        .unwrap();
    boss.create_queue("q", options).await.unwrap();
    let id = boss
        .send(
            "q",
            json!({"n": 10}),
            SendOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    (boss, id)
}

fn quick_polling() -> WorkOptions {
    WorkOptions::builder()
        .polling_interval(Duration::from_millis(500))
        .build()
        .unwrap()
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

async fn output(boss: &PgBoss, id: JobId) -> Option<Value> {
    boss.get_job_by_id("q", id)
        .await
        .unwrap()
        .unwrap()
        .output()
        .cloned()
}

fn sum_to(n: u64) -> u64 {
    (1..=n).sum()
}

#[tokio::test]
async fn a_blocking_handler_completes_its_job() {
    let (boss, id) = boss_with_job("blocking_complete").await;
    boss.work_blocking("q", quick_polling(), |jobs| {
        let n = jobs[0].data()["n"].as_u64().unwrap_or_default();
        Ok::<Value, HandlerError>(json!({"sum": sum_to(n)}))
    })
    .await
    .unwrap();
    assert!(reaches(&boss, id, JobState::Completed).await);
    assert_eq!(
        output(&boss, id).await,
        Some(json!({"sum": 55}))
    );
}

#[tokio::test]
async fn a_blocking_handler_error_fails_its_job() {
    let (boss, id) = boss_with_job("blocking_error").await;
    boss.work_blocking("q", quick_polling(), |_jobs| {
        Err::<Value, HandlerError>("too heavy".into())
    })
    .await
    .unwrap();
    assert!(reaches(&boss, id, JobState::Retry).await);
    assert_eq!(
        output(&boss, id)
            .await
            .and_then(|output| output.get("message").cloned()),
        Some(json!("too heavy"))
    );
}

#[tokio::test]
async fn a_blocking_handler_panic_fails_its_job() {
    let (boss, id) = boss_with_job("blocking_panic").await;
    boss.work_blocking(
        "q",
        quick_polling(),
        |_jobs| -> Result<Value, HandlerError> { panic!("boom") },
    )
    .await
    .unwrap();
    assert!(reaches(&boss, id, JobState::Retry).await);
    let message = output(&boss, id)
        .await
        .and_then(|output| output.get("message").cloned());
    assert!(
        message
            .as_ref()
            .and_then(Value::as_str)
            .is_some_and(|message| message.starts_with("handler panicked")),
        "{message:?}"
    );
}

/// The test runs on a single-threaded runtime: a handler that blocked that thread would never let
/// the test send the message that releases it.
#[tokio::test]
async fn a_blocking_handler_leaves_the_runtime_free() {
    let (boss, id) = boss_with_job("blocking_free").await;
    let (started, on_start) = mpsc::channel::<()>();
    let (release, on_release) = mpsc::channel::<()>();
    let on_release = std::sync::Mutex::new(on_release);
    boss.work_blocking("q", quick_polling(), move |_jobs| {
        started.send(()).ok();
        on_release
            .lock()
            .map_err(|error| error.to_string())?
            .recv_timeout(PATIENCE)
            .map_err(|error| error.to_string())?;
        Ok::<Value, HandlerError>(Value::Null)
    })
    .await
    .unwrap();
    assert!(
        common::eventually(PATIENCE, || async {
            on_start.try_recv().is_ok()
        })
        .await,
        "the handler starts"
    );
    release.send(()).unwrap();
    assert!(reaches(&boss, id, JobState::Completed).await);
}

#[tokio::test]
async fn a_typed_blocking_handler_gets_its_payload() {
    let (boss, id) = boss_with_job("blocking_typed").await;
    let digits = boss.queue::<Digits>("q").unwrap();
    digits
        .work_blocking(quick_polling(), |jobs| {
            Ok::<_, HandlerError>(json!({"sum": sum_to(jobs[0].data().n)}))
        })
        .await
        .unwrap();
    assert!(reaches(&boss, id, JobState::Completed).await);
    assert_eq!(
        output(&boss, id).await,
        Some(json!({"sum": 55}))
    );
}

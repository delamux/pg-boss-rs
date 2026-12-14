//! Attempt fencing and per-job cancellation signals (upstream `JobAttempt` and `job.signal`).

mod common;

use std::{sync::Arc, time::Duration};

use pg_boss::{
    CancelReason, CompleteOptions, FetchOptions, HandlerError, JobAttempt, JobState, QueueOptions,
    SendOptions, WorkOptions,
};
use serde_json::Value;
use tokio::sync::Mutex;

const PATIENCE: Duration = Duration::from_secs(5);

fn retrying() -> QueueOptions {
    QueueOptions::builder()
        .retry_limit(3)
        .retry_delay(Duration::ZERO)
        .build()
        .unwrap()
}

#[tokio::test]
async fn a_stale_attempt_leaves_the_retried_job_alone() {
    let boss = common::fresh_boss("fence_stale").await;
    boss.create_queue("q", retrying()).await.unwrap();
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    let first = boss.fetch("q", FetchOptions::default()).await.unwrap();
    boss.fail("q", &first, None).await.unwrap();
    let second = boss.fetch("q", FetchOptions::default()).await.unwrap();
    assert_eq!(second[0].retry_count(), 1);

    let stale = boss.complete("q", &first, None).await.unwrap();
    assert_eq!(stale.affected, 0);
    assert_eq!(stale.settled, Some(vec![]));
    let current = boss.complete("q", &second, None).await.unwrap();
    assert_eq!(current.affected, 1);
    assert_eq!(current.settled, Some(vec![id]));
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn every_settle_command_honours_the_fence() {
    let boss = common::fresh_boss("fence_commands").await;
    boss.create_queue("q", retrying()).await.unwrap();
    boss.send("q", None, SendOptions::default()).await.unwrap();
    let jobs = boss.fetch("q", FetchOptions::default()).await.unwrap();
    let stale = JobAttempt {
        id: jobs[0].id(),
        retry_count: 7,
    };
    assert_eq!(
        boss.touch("q", stale).await.unwrap().affected,
        0
    );
    assert_eq!(
        boss.cancel("q", stale).await.unwrap().affected,
        0
    );
    assert_eq!(
        boss.fail("q", stale, None).await.unwrap().affected,
        0
    );
    assert_eq!(
        boss.delete_job("q", stale).await.unwrap().affected,
        0
    );
    let touched = boss.touch("q", jobs[0].attempt()).await.unwrap();
    assert_eq!(
        touched.settled,
        Some(vec![jobs[0].id()])
    );
    assert_eq!(
        boss.delete_job("q", &jobs).await.unwrap().affected,
        1
    );
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn plain_ids_are_not_fenced() {
    let boss = common::fresh_boss("fence_ids").await;
    boss.create_queue("q", retrying()).await.unwrap();
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    boss.fetch("q", FetchOptions::default()).await.unwrap();
    let completed = boss.complete("q", &[id], None).await.unwrap();
    assert_eq!(completed.affected, 1);
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn include_queued_completes_jobs_not_started() {
    let boss = common::fresh_boss("fence_include_queued").await;
    boss.create_queue("q", QueueOptions::default())
        .await
        .unwrap();
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    let plain = boss.complete("q", &[id], None).await.unwrap();
    assert_eq!(plain.affected, 0);
    let queued = CompleteOptions {
        include_queued: true,
    };
    let completed = boss.complete_with("q", &[id], None, queued).await.unwrap();
    assert_eq!(completed.affected, 1);
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Completed);
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn the_heartbeat_trips_the_signal_of_a_job_whose_claim_is_gone() {
    let boss = common::fresh_boss("fence_claim_lost").await;
    let options = QueueOptions::builder()
        .retry_limit(0)
        .heartbeat(Duration::from_secs(10))
        .build()
        .unwrap();
    boss.create_queue("q", options).await.unwrap();
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    let reason = Arc::new(Mutex::new(None));
    let seen = reason.clone();
    let refresh = WorkOptions::builder()
        .heartbeat_refresh(Duration::from_millis(100))
        .build()
        .unwrap();
    boss.work("q", refresh, move |jobs| {
        let seen = seen.clone();
        async move {
            let signal = jobs[0].signal().clone();
            tokio::time::timeout(PATIENCE, signal.cancelled())
                .await
                .map_err(|_| -> HandlerError { "signal never tripped".into() })?;
            *seen.lock().await = signal.reason();
            Ok::<Value, HandlerError>(Value::Null)
        }
    })
    .await
    .unwrap();
    let active = common::eventually(PATIENCE, || async {
        boss.get_job_by_id("q", id)
            .await
            .unwrap()
            .is_some_and(|job| job.state() == JobState::Active)
    })
    .await;
    assert!(active);
    boss.cancel("q", &[id]).await.unwrap();
    let tripped = common::eventually(PATIENCE, || async {
        reason.lock().await.is_some()
    })
    .await;
    assert!(tripped);
    assert_eq!(
        *reason.lock().await,
        Some(CancelReason::ClaimLost)
    );
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Cancelled);
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn a_timeout_trips_the_batch_signal() {
    let boss = common::fresh_boss("fence_timeout").await;
    let options = QueueOptions::builder()
        .retry_limit(0)
        .expire_in(Duration::from_secs(1))
        .build()
        .unwrap();
    boss.create_queue("q", options).await.unwrap();
    boss.send("q", None, SendOptions::default()).await.unwrap();
    let signals = Arc::new(Mutex::new(Vec::new()));
    let kept = signals.clone();
    boss.work(
        "q",
        WorkOptions::default(),
        move |jobs| {
            let kept = kept.clone();
            async move {
                kept.lock().await.push(jobs[0].signal().clone());
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok::<Value, HandlerError>(Value::Null)
            }
        },
    )
    .await
    .unwrap();
    let tripped = common::eventually(PATIENCE, || async {
        signals
            .lock()
            .await
            .first()
            .is_some_and(|signal| signal.is_cancelled())
    })
    .await;
    assert!(tripped);
    assert_eq!(
        signals.lock().await[0].reason(),
        Some(CancelReason::Timeout)
    );
    boss.stop().await.unwrap();
}

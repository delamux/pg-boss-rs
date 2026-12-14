mod common;

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use pg_boss::{
    Error, HandlerError, JobId, JobState, PgBoss, QueueOptions, SendOptions, WorkOptions,
};
use serde_json::{Value, json};

const PATIENCE: Duration = Duration::from_secs(5);

fn queue(retry_limit: u32) -> QueueOptions {
    QueueOptions::builder()
        .retry_limit(retry_limit)
        .build()
        .unwrap()
}

fn slow_polling() -> WorkOptions {
    WorkOptions::builder()
        .polling_interval(Duration::from_secs(20))
        .build()
        .unwrap()
}

async fn state_of(boss: &PgBoss, id: JobId) -> Option<JobState> {
    boss.get_job_by_id("q", id)
        .await
        .unwrap()
        .map(|job| job.state())
}

async fn reaches(boss: &PgBoss, id: JobId, state: JobState) -> bool {
    common::eventually(PATIENCE, || async {
        state_of(boss, id).await == Some(state)
    })
    .await
}

#[tokio::test]
async fn completes_a_job_and_keeps_the_handler_output() {
    let boss = common::fresh_boss("work_complete").await;
    boss.create_queue("q", queue(0)).await.unwrap();
    let id = boss
        .send(
            "q",
            json!({"n": 2}),
            SendOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    boss.work(
        "q",
        WorkOptions::default(),
        |jobs| async move {
            Ok::<Value, HandlerError>(
                json!({"double": jobs[0].data()["n"].as_i64().unwrap_or(0) * 2}),
            )
        },
    )
    .await
    .unwrap();
    assert!(reaches(&boss, id, JobState::Completed).await);
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(
        job.output(),
        Some(&json!({"double": 4}))
    );
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn fails_a_job_with_the_handler_error() {
    let boss = common::fresh_boss("work_error").await;
    boss.create_queue("q", queue(0)).await.unwrap();
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    boss.work("q", WorkOptions::default(), |_| async {
        Err::<Value, HandlerError>("smtp down".into())
    })
    .await
    .unwrap();
    assert!(reaches(&boss, id, JobState::Failed).await);
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(
        job.output().unwrap()["message"],
        json!("smtp down")
    );
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn a_panicking_handler_fails_its_job_and_the_worker_keeps_going() {
    let boss = common::fresh_boss("work_panic").await;
    boss.create_queue("q", queue(0)).await.unwrap();
    let first = boss
        .send("q", json!(1), SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    boss.work(
        "q",
        WorkOptions::default(),
        |jobs| async move {
            if jobs[0].data() == &json!(1) {
                panic!("boom");
            }
            Ok::<Value, HandlerError>(Value::Null)
        },
    )
    .await
    .unwrap();
    assert!(reaches(&boss, first, JobState::Failed).await);
    let second = boss
        .send("q", json!(2), SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    assert!(reaches(&boss, second, JobState::Completed).await);
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn a_handler_past_the_expiration_is_cancelled_and_failed() {
    let boss = common::fresh_boss("work_timeout").await;
    let options = QueueOptions::builder()
        .retry_limit(0)
        .expire_in(Duration::from_secs(1))
        .build()
        .unwrap();
    boss.create_queue("q", options).await.unwrap();
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    boss.work("q", WorkOptions::default(), |_| async {
        tokio::time::sleep(Duration::from_secs(10)).await;
        Ok::<Value, HandlerError>(Value::Null)
    })
    .await
    .unwrap();
    assert!(reaches(&boss, id, JobState::Failed).await);
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(
        job.output().unwrap()["message"],
        json!("handler execution exceeded 1s")
    );
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn hands_batches_to_the_handler() {
    let boss = common::fresh_boss("work_batch").await;
    boss.create_queue("q", queue(0)).await.unwrap();
    let jobs = (0..3).map(|n| (Some(json!(n)), SendOptions::default()));
    let ids = boss.insert("q", jobs).await.unwrap();
    let largest = Arc::new(AtomicUsize::new(0));
    let seen = largest.clone();
    let options = WorkOptions::builder().batch_size(3).build().unwrap();
    boss.work("q", options, move |jobs| {
        seen.fetch_max(jobs.len(), Ordering::SeqCst);
        async { Ok::<Value, HandlerError>(json!("ignored for batches")) }
    })
    .await
    .unwrap();
    for id in ids {
        assert!(reaches(&boss, id, JobState::Completed).await);
    }
    assert_eq!(largest.load(Ordering::SeqCst), 3);
    let job = boss.get_job_by_id("q", JobId::nil()).await.unwrap();
    assert!(job.is_none());
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn a_send_wakes_local_workers_without_waiting_for_the_poll() {
    let boss = common::fresh_boss("work_local_wake").await;
    boss.create_queue("q", queue(0)).await.unwrap();
    boss.work("q", slow_polling(), |_| async {
        Ok::<Value, HandlerError>(Value::Null)
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    assert!(reaches(&boss, id, JobState::Completed).await);
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn notify_wakes_workers_of_another_client() {
    let worker = common::fresh_boss_with("work_notify", |builder| {
        builder.listen_notify(true)
    })
    .await;
    let options = QueueOptions::builder()
        .retry_limit(0)
        .notify(true)
        .build()
        .unwrap();
    worker.create_queue("q", options).await.unwrap();
    worker
        .work("q", slow_polling(), |_| async {
            Ok::<Value, HandlerError>(Value::Null)
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;

    let sender = common::another_boss("work_notify", |builder| builder).await;
    let id = sender
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    assert!(reaches(&worker, id, JobState::Completed).await);
    worker.stop().await.unwrap();
}

#[tokio::test]
async fn off_work_stops_the_queue_workers() {
    let boss = common::fresh_boss("work_off").await;
    boss.create_queue("q", queue(0)).await.unwrap();
    boss.work("q", WorkOptions::default(), |_| async {
        Ok::<Value, HandlerError>(Value::Null)
    })
    .await
    .unwrap();
    boss.off_work("q").await.unwrap();
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        state_of(&boss, id).await,
        Some(JobState::Created)
    );
}

#[tokio::test]
async fn a_stopped_client_refuses_new_workers() {
    let boss = common::fresh_boss("work_stopped").await;
    boss.stop().await.unwrap();
    let result = boss
        .work("q", WorkOptions::default(), |_| async {
            Ok::<Value, HandlerError>(Value::Null)
        })
        .await;
    assert!(matches!(result, Err(Error::Stopped)));
}

#[tokio::test]
async fn heartbeats_keep_a_long_job_alive() {
    let boss = common::fresh_boss("work_heartbeat").await;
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
    let refresh = WorkOptions::builder()
        .heartbeat_refresh(Duration::from_millis(200))
        .build()
        .unwrap();
    boss.work("q", refresh, |_| async {
        tokio::time::sleep(Duration::from_millis(3000)).await;
        Ok::<Value, HandlerError>(Value::Null)
    })
    .await
    .unwrap();
    assert!(reaches(&boss, id, JobState::Active).await);
    let heartbeat = async || {
        boss.get_job_by_id("q", id)
            .await
            .unwrap()
            .unwrap()
            .heartbeat_on()
    };
    let first = heartbeat().await;
    // Poll rather than sample once: a heartbeat commit can stall behind a busy disk.
    let mut refreshed = false;
    for _ in 0..25 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if heartbeat().await > first {
            refreshed = true;
            break;
        }
    }
    assert!(
        refreshed,
        "the heartbeat never moved past {first:?}"
    );
    assert!(reaches(&boss, id, JobState::Completed).await);
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn a_stop_past_its_timeout_fails_the_jobs_still_held() {
    let boss = common::fresh_boss("work_stop_deadline").await;
    boss.create_queue(
        "q",
        pg_boss::QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    let started = std::sync::Arc::new(tokio::sync::Notify::new());
    let signal = started.clone();
    boss.work(
        "q",
        pg_boss::WorkOptions::default(),
        move |_| {
            let signal = signal.clone();
            async move {
                signal.notify_one();
                tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                Ok(serde_json::Value::Null)
            }
        },
    )
    .await
    .unwrap();
    let id = boss
        .send(
            "q",
            None,
            pg_boss::SendOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    started.notified().await;

    let began = std::time::Instant::now();
    boss.stop_with(
        pg_boss::StopOptions::default()
            .timeout(std::time::Duration::from_secs(1))
            .close(false),
    )
    .await
    .unwrap();
    assert!(began.elapsed() < std::time::Duration::from_secs(5));
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(
        job.output().unwrap()["message"],
        "pg-boss shut down while active"
    );
    assert_ne!(job.state(), pg_boss::JobState::Active);
}

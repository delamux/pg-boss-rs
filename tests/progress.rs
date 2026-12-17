//! Job progress: a running job reports how far it has come under the `progress` key of its output.

mod common;

use std::time::Duration;

use pg_boss::{Event, FetchOptions, Job, JobAttempt, PgBoss, Progress, QueueOptions, SendOptions};
use serde_json::json;

fn halfway() -> Progress {
    Progress::new(0.5).unwrap().with_message("step 2 of 4")
}

async fn running(boss: &PgBoss) -> Job {
    boss.send(
        "q",
        json!({"to": "ada"}),
        SendOptions::default(),
    )
    .await
    .unwrap();
    boss.fetch("q", FetchOptions::default())
        .await
        .unwrap()
        .remove(0)
}

#[tokio::test]
async fn a_running_job_reports_its_progress_where_anyone_can_read_it() {
    let boss = common::boss_with_queue("progress_read").await;
    let job = running(&boss).await;
    let reported = boss.progress("q", &job, halfway()).await.unwrap();
    assert_eq!(reported.affected, 1);
    let details = boss.get_job_by_id("q", job.id()).await.unwrap().unwrap();
    assert_eq!(details.progress(), Some(halfway()));
    assert_eq!(
        details.output(),
        Some(&json!({"progress": {"fraction": 0.5, "message": "step 2 of 4"}}))
    );
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn progress_keeps_what_the_last_attempt_left_in_the_output() {
    let retrying = QueueOptions::builder()
        .retry_limit(1)
        .retry_delay(Duration::ZERO)
        .build()
        .unwrap();
    let boss = common::boss_with_queue_options("progress_keeps", retrying).await;
    let first = running(&boss).await;
    boss.fail(
        "q",
        &first,
        json!({"message": "smtp timeout"}),
    )
    .await
    .unwrap();
    let second = boss
        .fetch("q", FetchOptions::default())
        .await
        .unwrap()
        .remove(0);
    boss.progress("q", &second, halfway()).await.unwrap();
    let details = boss.get_job_by_id("q", second.id()).await.unwrap().unwrap();
    assert_eq!(
        details.output(),
        Some(&json!({
            "message": "smtp timeout",
            "progress": {"fraction": 0.5, "message": "step 2 of 4"}
        }))
    );
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn progress_ends_when_the_job_settles() {
    let boss = common::boss_with_queue("progress_settles").await;
    let job = running(&boss).await;
    boss.progress("q", &job, halfway()).await.unwrap();
    boss.complete("q", &job, json!({"sent": true}))
        .await
        .unwrap();
    let details = boss.get_job_by_id("q", job.id()).await.unwrap().unwrap();
    assert_eq!(details.progress(), None);
    assert_eq!(
        details.output(),
        Some(&json!({"sent": true}))
    );
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn only_a_job_still_active_under_its_attempt_takes_progress() {
    let boss = common::boss_with_queue("progress_fenced").await;
    let job = running(&boss).await;
    let stale = JobAttempt {
        id: job.id(),
        retry_count: 7,
    };
    assert_eq!(
        boss.progress("q", stale, halfway()).await.unwrap().affected,
        0
    );
    let waiting = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        boss.progress("q", vec![waiting], halfway())
            .await
            .unwrap()
            .affected,
        0
    );
    let details = boss.get_job_by_id("q", waiting).await.unwrap().unwrap();
    assert_eq!(details.output(), None);
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn progress_refreshes_the_heartbeat() {
    let boss = common::boss_with_queue("progress_heartbeat").await;
    let job = running(&boss).await;
    let before = boss
        .get_job_by_id("q", job.id())
        .await
        .unwrap()
        .unwrap()
        .heartbeat_on();
    tokio::time::sleep(Duration::from_millis(20)).await;
    boss.progress("q", &job, halfway()).await.unwrap();
    let after = boss
        .get_job_by_id("q", job.id())
        .await
        .unwrap()
        .unwrap()
        .heartbeat_on();
    assert!(
        after > before,
        "{after:?} should be later than {before:?}"
    );
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn progress_is_emitted_as_an_event() {
    let boss = common::boss_with_queue("progress_event").await;
    let mut events = boss.events();
    let job = running(&boss).await;
    boss.progress("q", &job, halfway()).await.unwrap();
    let event = common::next_matching(&mut events, |event| {
        matches!(event, Event::Progress { .. })
    })
    .await;
    assert_eq!(
        event,
        Event::Progress {
            queue: job.name().clone(),
            id: job.id(),
            progress: halfway(),
        }
    );
    boss.stop().await.unwrap();
}

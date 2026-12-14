mod common;

use std::time::Duration;

use pg_boss::{FetchOptions, JobResult, JobState, PgBoss, QueueOptions, SendOptions, WorkOptions};
use serde_json::json;
use uuid::Uuid;

async fn boss_with_queues(schema: &str) -> PgBoss {
    let boss = common::fresh_boss(schema).await;
    boss.create_queue(
        "dlq",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    let options = QueueOptions::builder()
        .retry_limit(3)
        .retry_delay(Duration::from_secs(60))
        .dead_letter("dlq")
        .build()
        .unwrap();
    boss.create_queue("q", options).await.unwrap();
    boss
}

#[tokio::test]
async fn settles_each_job_on_its_own() {
    let boss = boss_with_queues("per_job_settle").await;
    let mut ids = Vec::new();
    for n in 0..4 {
        ids.push(
            boss.send(
                "q",
                json!({"n": n}),
                SendOptions::default(),
            )
            .await
            .unwrap()
            .unwrap(),
        );
    }
    let options = WorkOptions::builder().batch_size(4).build().unwrap();
    boss.work_per_job("q", options, |jobs| async move {
        Ok(jobs
            .iter()
            .filter_map(|job| match job.data()["n"].as_i64() {
                Some(0) => Some(JobResult::completed(
                    job.id(),
                    json!({"ok": 0}),
                )),
                Some(1) => Some(JobResult::failed(
                    job.id(),
                    json!({"retry": 1}),
                )),
                Some(2) => Some(JobResult::dead_letter(
                    job.id(),
                    json!({"poison": 2}),
                )),
                _ => None,
            })
            .collect())
    })
    .await
    .unwrap();

    let result = boss
        .drain(Some("q"), Some(Duration::from_secs(10)))
        .await
        .unwrap();
    assert_eq!(
        (result.processed, result.failed),
        (4, 3)
    );
    boss.stop().await.unwrap();

    let job = |id: Uuid| {
        let boss = boss.clone();
        async move { boss.get_job_by_id("q", id).await.unwrap().unwrap() }
    };
    let completed = job(ids[0]).await;
    assert_eq!(completed.state(), JobState::Completed);
    assert_eq!(
        completed.output(),
        Some(&json!({"ok": 0}))
    );

    let retried = job(ids[1]).await;
    assert_eq!(retried.state(), JobState::Retry);
    assert_eq!(
        retried.output(),
        Some(&json!({"retry": 1}))
    );

    let poisoned = job(ids[2]).await;
    assert_eq!(poisoned.state(), JobState::Failed);
    assert_eq!(
        poisoned.output(),
        Some(&json!({"poison": 2}))
    );

    let omitted = job(ids[3]).await;
    assert_eq!(omitted.state(), JobState::Retry);
    assert_eq!(
        omitted.output().unwrap()["message"],
        json!("no disposition returned by handler")
    );

    let dead = boss
        .fetch_details("dlq", FetchOptions::default())
        .await
        .unwrap();
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].job().data(), &json!({"n": 2}));
}

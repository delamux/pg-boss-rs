mod common;

use std::time::Duration;

use pg_boss::{
    FetchOptions, FindJobs, JobState, JobTarget, JobUpdate, KeyMatch, PgBoss, QueueOptions,
    SendOptions, StartAfter,
};
use serde_json::json;

async fn boss_with_queue(schema: &str) -> PgBoss {
    let boss = common::fresh_boss(schema).await;
    boss.create_queue(
        "q",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    boss
}

fn keyed(key: &str) -> SendOptions {
    SendOptions::builder().singleton_key(key).build().unwrap()
}

#[tokio::test]
async fn updates_a_waiting_job_by_id() {
    let boss = boss_with_queue("edit_by_id").await;
    let id = boss
        .send(
            "q",
            json!({"v": 1}),
            SendOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    let changes = JobUpdate::builder()
        .data(json!({"v": 2}))
        .priority(9)
        .retry_limit(5)
        .build()
        .unwrap();
    assert_eq!(
        boss.update("q", JobTarget::Id(id), changes).await.unwrap(),
        vec![id]
    );
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.job().data(), &json!({"v": 2}));
    assert_eq!(job.priority(), 9);
    assert_eq!(job.retry_limit(), 5);
}

#[tokio::test]
async fn leaves_started_jobs_alone() {
    let boss = boss_with_queue("edit_started").await;
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    boss.fetch("q", FetchOptions::default()).await.unwrap();
    let changes = JobUpdate::builder().priority(1).build().unwrap();
    assert!(
        boss.update("q", JobTarget::Id(id), changes)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn targets_the_newest_oldest_or_all_jobs_of_a_key() {
    let boss = boss_with_queue("edit_by_key").await;
    let first = boss.send("q", None, keyed("k")).await.unwrap().unwrap();
    let second = boss.send("q", None, keyed("k")).await.unwrap().unwrap();
    let bump = || JobUpdate::builder().priority(3).build().unwrap();
    assert_eq!(
        boss.update("q", JobTarget::key("k"), bump()).await.unwrap(),
        vec![second]
    );
    let oldest = JobTarget::Key("k".into(), KeyMatch::Oldest);
    assert_eq!(
        boss.update("q", oldest, bump()).await.unwrap(),
        vec![first]
    );
    let all = JobTarget::Key("k".into(), KeyMatch::All);
    assert_eq!(
        boss.update("q", all, bump()).await.unwrap().len(),
        2
    );
}

#[tokio::test]
async fn moving_the_start_moves_the_retention_window() {
    let boss = boss_with_queue("edit_start").await;
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    let before = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    let window = before.keep_until().duration_since(before.start_after());
    let changes = JobUpdate::builder()
        .start_after(StartAfter::Delay(Duration::from_secs(
            3600,
        )))
        .build()
        .unwrap();
    boss.update("q", JobTarget::Id(id), changes).await.unwrap();
    let after = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert!(after.start_after() > before.start_after());
    assert_eq!(
        after.keep_until().duration_since(after.start_after()),
        window
    );
}

#[tokio::test]
async fn upsert_inserts_then_updates() {
    let boss = boss_with_queue("edit_upsert").await;
    let changes = || JobUpdate::builder().data(json!({"n": 1})).build().unwrap();
    let first = boss
        .upsert("q", JobTarget::key("k"), changes())
        .await
        .unwrap();
    assert_eq!((first.inserted, first.updated), (1, 0));
    let second = boss
        .upsert("q", JobTarget::key("k"), changes())
        .await
        .unwrap();
    assert_eq!(
        (second.inserted, second.updated),
        (0, 1)
    );
    assert_eq!(second.jobs, first.jobs);
    let job = boss
        .get_job_by_id("q", first.jobs[0])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.singleton_key(), Some("k"));
}

#[tokio::test]
async fn restore_returns_a_fetched_job_to_the_queue() {
    let boss = boss_with_queue("edit_restore").await;
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    boss.fetch("q", FetchOptions::default()).await.unwrap();
    boss.restore("q", &[id]).await.unwrap();
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Created);
    assert_eq!(job.started_on(), None);
    let again = boss.fetch("q", FetchOptions::default()).await.unwrap();
    assert_eq!(again[0].retry_count(), 0);
}

#[tokio::test]
async fn finds_jobs_by_key_data_and_page() {
    let boss = boss_with_queue("edit_find").await;
    let a = boss
        .send(
            "q",
            json!({"tenant": "a", "n": 1}),
            keyed("x"),
        )
        .await
        .unwrap()
        .unwrap();
    let b = boss
        .send(
            "q",
            json!({"tenant": "b"}),
            SendOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    boss.send(
        "q",
        json!({"tenant": "a", "n": 2}),
        SendOptions::default(),
    )
    .await
    .unwrap();

    let by_key = boss
        .find_jobs(
            "q",
            FindJobs::builder().key("x").build().unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        by_key.iter().map(|job| job.job().id()).collect::<Vec<_>>(),
        vec![a]
    );
    let by_data = boss
        .find_jobs(
            "q",
            FindJobs::builder()
                .data(json!({"tenant": "a"}))
                .build()
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(by_data.len(), 2);
    let page = boss
        .find_jobs(
            "q",
            FindJobs::builder().after(a).limit(1).build().unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(page[0].job().id(), b);
}

#[tokio::test]
async fn reports_the_installed_version() {
    let boss = common::fresh_boss("edit_version").await;
    assert!(boss.is_installed().await.unwrap());
    assert_eq!(
        boss.schema_version().await.unwrap(),
        Some(49)
    );
    let missing = pg_boss::PgBoss::builder()
        .pool(common::pool().await)
        .schema("edit_never_installed")
        .build()
        .unwrap();
    assert!(!missing.is_installed().await.unwrap());
}

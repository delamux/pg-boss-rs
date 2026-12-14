mod common;

use pg_boss::{
    FetchOptions, FindJobs, JobState, PgBoss, QueueOptions, QueuePolicy, RedriveOptions,
    SendOptions,
};
use serde_json::{Value, json};
use uuid::Uuid;

async fn boss_with_dead_letters(schema: &str, policy: QueuePolicy) -> PgBoss {
    let boss = common::fresh_boss(schema).await;
    boss.create_queue(
        "dlq",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    let options = QueueOptions::builder()
        .policy(policy)
        .retry_limit(0)
        .dead_letter("dlq")
        .build()
        .unwrap();
    boss.create_queue("q", options).await.unwrap();
    boss
}

async fn dead_letter(boss: &PgBoss, data: Value, options: SendOptions) -> Uuid {
    let id = boss.send("q", data, options).await.unwrap().unwrap();
    let fetched = boss
        .fetch(
            "q",
            FetchOptions::builder().batch_size(10).build().unwrap(),
        )
        .await
        .unwrap();
    assert!(fetched.iter().any(|job| job.id() == id));
    boss.fail("q", &[id], None).await.unwrap();
    id
}

#[tokio::test]
async fn moves_dead_letters_back_to_their_source() {
    let boss = boss_with_dead_letters("redrive_back", QueuePolicy::Standard).await;
    dead_letter(
        &boss,
        json!({"n": 1}),
        SendOptions::default(),
    )
    .await;
    dead_letter(
        &boss,
        json!({"n": 2}),
        SendOptions::default(),
    )
    .await;

    let preview = boss
        .preview_redrive("dlq", RedriveOptions::default())
        .await
        .unwrap();
    assert_eq!(
        (preview.total, preview.unroutable),
        (2, 0)
    );
    assert_eq!(
        preview.destinations,
        vec![("q".to_string(), 2)]
    );

    let only_first = RedriveOptions::builder()
        .data(json!({"n": 1}))
        .build()
        .unwrap();
    assert_eq!(
        boss.redrive("dlq", only_first).await.unwrap(),
        1
    );
    let back = boss
        .fetch_details("q", FetchOptions::default())
        .await
        .unwrap();
    assert_eq!(back[0].job().data(), &json!({"n": 1}));
    assert_eq!(back[0].job().retry_count(), 0);
    let left = boss.find_jobs("dlq", FindJobs::default()).await.unwrap();
    assert_eq!(left.len(), 1);
}

#[tokio::test]
async fn jobs_without_a_source_need_a_destination() {
    let boss = boss_with_dead_letters("redrive_orphans", QueuePolicy::Standard).await;
    boss.create_queue(
        "elsewhere",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    boss.send(
        "dlq",
        json!({"direct": true}),
        SendOptions::default(),
    )
    .await
    .unwrap();

    let preview = boss
        .preview_redrive("dlq", RedriveOptions::default())
        .await
        .unwrap();
    assert_eq!(
        (preview.total, preview.unroutable),
        (1, 1)
    );
    assert_eq!(
        boss.redrive("dlq", RedriveOptions::default())
            .await
            .unwrap(),
        0
    );

    let routed = RedriveOptions::builder()
        .destination("elsewhere")
        .build()
        .unwrap();
    assert_eq!(
        boss.redrive("dlq", routed).await.unwrap(),
        1
    );
    assert_eq!(
        boss.fetch("elsewhere", FetchOptions::default())
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn a_conflicting_redrive_fails_the_job_in_place() {
    let boss = boss_with_dead_letters("redrive_conflict", QueuePolicy::Short).await;
    let keyed = || SendOptions::builder().singleton_key("k").build().unwrap();
    dead_letter(&boss, json!({}), keyed()).await;
    boss.send("q", None, keyed()).await.unwrap().unwrap();

    assert_eq!(
        boss.redrive("dlq", RedriveOptions::default())
            .await
            .unwrap(),
        0
    );
    let found = boss.find_jobs("dlq", FindJobs::default()).await.unwrap();
    let job = &found[0];
    assert_eq!(job.state(), JobState::Failed);
    assert_eq!(
        job.output().unwrap()["reason"],
        json!("redrive_conflict")
    );
}

#[tokio::test]
async fn lists_keys_a_failure_blocks() {
    let boss = common::fresh_boss("redrive_blocked").await;
    let options = QueueOptions::builder()
        .policy(QueuePolicy::KeyStrictFifo)
        .retry_limit(0)
        .build()
        .unwrap();
    boss.create_queue("q", options).await.unwrap();
    for key in ["b", "a", "c"] {
        let id = boss
            .send(
                "q",
                None,
                SendOptions::builder().singleton_key(key).build().unwrap(),
            )
            .await
            .unwrap()
            .unwrap();
        boss.fetch(
            "q",
            FetchOptions::builder().batch_size(5).build().unwrap(),
        )
        .await
        .unwrap();
        if key != "c" {
            boss.fail("q", &[id], None).await.unwrap();
        }
    }
    assert_eq!(
        boss.get_blocked_keys("q", None, None).await.unwrap(),
        vec!["a", "b"]
    );
    assert_eq!(
        boss.get_blocked_keys("q", Some("a"), Some(5))
            .await
            .unwrap(),
        vec!["b"]
    );

    boss.create_queue(
        "plain",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    assert!(boss.get_blocked_keys("plain", None, None).await.is_err());
}

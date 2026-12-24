mod common;

use std::time::Duration;

use pg_boss::{Backoff, Error, Page, QueueOptions, QueuePolicy, UpdateQueueOptions};

fn defaults() -> QueueOptions {
    QueueOptions::builder().build().unwrap()
}

#[tokio::test]
async fn creates_a_queue_with_upstream_defaults() {
    let boss = common::fresh_boss("queue_create").await;
    boss.create_queue("emails", defaults()).await.unwrap();
    let queue = boss.find_queue("emails").await.unwrap().unwrap();
    assert_eq!(queue.name().as_str(), "emails");
    assert_eq!(queue.policy(), QueuePolicy::Standard);
    assert_eq!(queue.retry_limit(), 2);
    assert_eq!(queue.retry_delay(), Duration::ZERO);
    assert_eq!(queue.backoff(), Backoff::Fixed);
    assert_eq!(
        queue.expire_in(),
        Duration::from_secs(900)
    );
    assert_eq!(
        queue.retention(),
        Duration::from_secs(1_209_600)
    );
    assert_eq!(
        queue.delete_after(),
        Duration::from_secs(604_800)
    );
    assert_eq!(queue.heartbeat(), None);
    assert_eq!(queue.dead_letter(), None);
    assert!(!queue.partition());
    assert!(!queue.is_paused());
}

#[tokio::test]
async fn creating_an_existing_queue_keeps_the_first_one() {
    let boss = common::fresh_boss("queue_create_twice").await;
    let first = QueueOptions::builder().retry_limit(7).build().unwrap();
    boss.create_queue("emails", first).await.unwrap();
    boss.create_queue("emails", defaults()).await.unwrap();
    assert_eq!(
        boss.find_queue("emails")
            .await
            .unwrap()
            .unwrap()
            .retry_limit(),
        7
    );
}

#[tokio::test]
async fn rejects_invalid_queue_names() {
    let boss = common::fresh_boss("queue_invalid_name").await;
    let result = boss.create_queue("bad name!", defaults()).await;
    assert!(matches!(
        result,
        Err(Error::InvalidQueueName(_))
    ));
}

#[tokio::test]
async fn missing_queue_reads_as_none() {
    let boss = common::fresh_boss("queue_missing").await;
    assert!(boss.find_queue("nope").await.unwrap().is_none());
}

#[tokio::test]
async fn lists_queues_sorted_by_name_and_pages_them() {
    let boss = common::fresh_boss("queue_list").await;
    for name in ["c", "a", "b"] {
        boss.create_queue(name, defaults()).await.unwrap();
    }
    let names: Vec<String> = boss
        .queues()
        .await
        .unwrap()
        .iter()
        .map(|queue| queue.name().to_string())
        .collect();
    assert_eq!(names, ["a", "b", "c"]);
    let page = boss
        .queues_page(Page::default().after("a".to_string()).limit(1))
        .await
        .unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].name().as_str(), "b");
}

#[tokio::test]
async fn updates_queue_settings() {
    let boss = common::fresh_boss("queue_update").await;
    boss.create_queue("dlq", defaults()).await.unwrap();
    boss.create_queue("emails", defaults()).await.unwrap();
    let changes = UpdateQueueOptions::builder()
        .retry_limit(9)
        .retry_delay(Duration::from_secs(5))
        .backoff(Backoff::Exponential {
            max_delay: Some(Duration::from_secs(60)),
        })
        .expire_in(Duration::from_secs(30))
        .retention(Duration::from_secs(120))
        .delete_after(Duration::ZERO)
        .heartbeat(Duration::from_secs(10))
        .dead_letter("dlq")
        .build()
        .unwrap();
    boss.update_queue("emails", changes).await.unwrap();
    let queue = boss.find_queue("emails").await.unwrap().unwrap();
    assert_eq!(queue.retry_limit(), 9);
    assert_eq!(
        queue.retry_delay(),
        Duration::from_secs(5)
    );
    assert_eq!(
        queue.backoff(),
        Backoff::Exponential {
            max_delay: Some(Duration::from_secs(60))
        }
    );
    assert_eq!(
        queue.expire_in(),
        Duration::from_secs(30)
    );
    assert_eq!(
        queue.retention(),
        Duration::from_secs(120)
    );
    assert_eq!(queue.delete_after(), Duration::ZERO);
    assert_eq!(
        queue.heartbeat(),
        Some(Duration::from_secs(10))
    );
    assert_eq!(
        queue.dead_letter().map(|name| name.as_str()),
        Some("dlq")
    );
}

#[tokio::test]
async fn clears_the_dead_letter_and_heartbeat_but_keeps_them_otherwise() {
    let boss = common::fresh_boss("queue_clear").await;
    boss.create_queue("dlq", defaults()).await.unwrap();
    let options = QueueOptions::builder()
        .dead_letter("dlq")
        .heartbeat(Duration::from_secs(30))
        .build()
        .unwrap();
    boss.create_queue("emails", options).await.unwrap();
    let unrelated = UpdateQueueOptions::builder()
        .retry_limit(1)
        .build()
        .unwrap();
    boss.update_queue("emails", unrelated).await.unwrap();
    let kept = boss.find_queue("emails").await.unwrap().unwrap();
    assert!(kept.dead_letter().is_some());
    assert!(kept.heartbeat().is_some());
    let clear = UpdateQueueOptions::builder()
        .clear_dead_letter()
        .clear_heartbeat()
        .build()
        .unwrap();
    boss.update_queue("emails", clear).await.unwrap();
    let cleared = boss.find_queue("emails").await.unwrap().unwrap();
    assert_eq!(cleared.dead_letter(), None);
    assert_eq!(cleared.heartbeat(), None);
}

#[tokio::test]
async fn dead_letter_must_exist_and_differ_from_the_queue() {
    let boss = common::fresh_boss("queue_dead_letter_rules").await;
    let missing = QueueOptions::builder()
        .dead_letter("ghost")
        .build()
        .unwrap();
    assert!(matches!(
        boss.create_queue("emails", missing).await,
        Err(Error::QueueNotFound(name)) if name == "ghost"
    ));
    let itself = QueueOptions::builder()
        .dead_letter("emails")
        .build()
        .unwrap();
    assert!(matches!(
        boss.create_queue("emails", itself).await,
        Err(Error::InvalidOption {
            option: "dead_letter",
            ..
        })
    ));
}

#[tokio::test]
async fn deleting_a_missing_queue_is_a_no_op() {
    let boss = common::fresh_boss("queue_delete_missing").await;
    boss.delete_queue("nope").await.unwrap();
}

#[tokio::test]
async fn deletes_and_recreates_a_queue() {
    let boss = common::fresh_boss("queue_delete_recreate").await;
    boss.create_queue("emails", defaults()).await.unwrap();
    boss.delete_queue("emails").await.unwrap();
    assert!(boss.find_queue("emails").await.unwrap().is_none());
    boss.create_queue("emails", defaults()).await.unwrap();
    assert!(boss.find_queue("emails").await.unwrap().is_some());
}

#[tokio::test]
async fn deletes_a_partitioned_queue_with_its_table() {
    let boss = common::fresh_boss("queue_delete_partition").await;
    let options = QueueOptions::builder()
        .partition(true)
        .policy(QueuePolicy::Singleton)
        .build()
        .unwrap();
    boss.create_queue("emails", options).await.unwrap();
    assert!(
        boss.find_queue("emails")
            .await
            .unwrap()
            .unwrap()
            .partition()
    );
    assert_eq!(partition_tables(&boss).await, 1);
    boss.delete_queue("emails").await.unwrap();
    assert_eq!(partition_tables(&boss).await, 0);
}

async fn partition_tables(boss: &pg_boss::PgBoss) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM pg_tables WHERE schemaname = 'queue_delete_partition' AND tablename ~ '^j[0-9a-f]{56}$'",
    )
    .fetch_one(boss.pool())
    .await
    .unwrap()
}

#[tokio::test]
async fn refuses_to_delete_a_queue_used_as_dead_letter() {
    let boss = common::fresh_boss("queue_delete_in_use").await;
    boss.create_queue("dlq", defaults()).await.unwrap();
    let options = QueueOptions::builder().dead_letter("dlq").build().unwrap();
    boss.create_queue("emails", options).await.unwrap();
    assert!(matches!(
        boss.delete_queue("dlq").await,
        Err(Error::QueueInUse { referrer, .. }) if referrer == "emails"
    ));
}

#[tokio::test]
async fn pauses_and_resumes_a_queue() {
    let boss = common::fresh_boss("queue_pause").await;
    boss.create_queue("emails", defaults()).await.unwrap();
    boss.pause_queue("emails").await.unwrap();
    assert!(
        boss.find_queue("emails")
            .await
            .unwrap()
            .unwrap()
            .is_paused()
    );
    boss.resume_queue("emails").await.unwrap();
    assert!(
        !boss
            .find_queue("emails")
            .await
            .unwrap()
            .unwrap()
            .is_paused()
    );
    assert!(matches!(
        boss.pause_queue("nope").await,
        Err(Error::QueueNotFound(_))
    ));
}

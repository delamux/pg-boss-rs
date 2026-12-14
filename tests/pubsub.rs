mod common;

use pg_boss::{Error, FetchOptions, QueueOptions, SendOptions};
use serde_json::json;

#[tokio::test]
async fn publishes_to_every_subscribed_queue() {
    let boss = common::fresh_boss("pubsub_publish").await;
    for name in ["mail", "audit", "other"] {
        boss.create_queue(
            name,
            QueueOptions::builder().build().unwrap(),
        )
        .await
        .unwrap();
    }
    boss.subscribe("user.created", "mail").await.unwrap();
    boss.subscribe("user.created", "audit").await.unwrap();
    boss.subscribe("user.created", "audit").await.unwrap();
    boss.publish(
        "user.created",
        json!({"id": 7}),
        SendOptions::default(),
    )
    .await
    .unwrap();
    for name in ["mail", "audit"] {
        let jobs = boss.fetch(name, FetchOptions::default()).await.unwrap();
        assert_eq!(jobs[0].data(), &json!({"id": 7}));
    }
    assert!(
        boss.fetch("other", FetchOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn unsubscribed_queues_stop_receiving() {
    let boss = common::fresh_boss("pubsub_unsubscribe").await;
    boss.create_queue(
        "mail",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    boss.subscribe("e", "mail").await.unwrap();
    boss.unsubscribe("e", "mail").await.unwrap();
    boss.publish("e", None, SendOptions::default())
        .await
        .unwrap();
    assert!(
        boss.fetch("mail", FetchOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn lists_subscriptions_by_event_and_page() {
    let boss = common::fresh_boss("pubsub_list").await;
    for name in ["q1", "q2"] {
        boss.create_queue(
            name,
            QueueOptions::builder().build().unwrap(),
        )
        .await
        .unwrap();
    }
    for (event, name) in [("a", "q1"), ("a", "q2"), ("b", "q1")] {
        boss.subscribe(event, name).await.unwrap();
    }
    let all = boss.get_subscriptions(None, None, None).await.unwrap();
    assert_eq!(all.len(), 3);
    let only_a = boss.get_subscriptions(Some("a"), None, None).await.unwrap();
    assert_eq!(only_a.len(), 2);
    let page = boss
        .get_subscriptions(None, Some(("a", "q1")), Some(1))
        .await
        .unwrap();
    assert_eq!(page[0].name().as_str(), "q2");
}

#[tokio::test]
async fn subscribing_a_missing_queue_fails() {
    let boss = common::fresh_boss("pubsub_missing").await;
    assert!(matches!(
        boss.subscribe("e", "ghost").await,
        Err(Error::QueueNotFound(name)) if name == "ghost"
    ));
}

#[tokio::test]
async fn deleting_a_queue_drops_its_subscriptions() {
    let boss = common::fresh_boss("pubsub_deleted").await;
    for name in ["mail", "gone"] {
        boss.create_queue(
            name,
            QueueOptions::builder().build().unwrap(),
        )
        .await
        .unwrap();
        boss.subscribe("e", name).await.unwrap();
    }
    boss.delete_queue("gone").await.unwrap();
    boss.publish("e", None, SendOptions::default())
        .await
        .unwrap();
    assert_eq!(
        boss.fetch("mail", FetchOptions::default())
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        boss.get_subscriptions(Some("e"), None, None)
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn rejects_a_blank_event() {
    let boss = common::fresh_boss("pubsub_blank").await;
    assert!(matches!(
        boss.publish("", None, SendOptions::default()).await,
        Err(Error::InvalidOption {
            option: "event",
            ..
        })
    ));
}

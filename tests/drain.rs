mod common;

use std::time::Duration;

use pg_boss::{DrainOptions, FlowJob, PgBoss, QueueOptions, WorkOptions};
use serde_json::{Value, json};

async fn boss_with_queue(schema: &str) -> PgBoss {
    let options = QueueOptions::builder().retry_limit(0).build().unwrap();
    common::boss_with_queue_options(schema, options).await
}

fn slow_polling() -> WorkOptions {
    WorkOptions::builder()
        .polling_interval(Duration::from_secs(20))
        .notify_polling_interval(Duration::from_secs(30))
        .build()
        .unwrap()
}

#[tokio::test]
async fn waits_for_workers_to_empty_the_queue() {
    let boss = boss_with_queue("drain_empty").await;
    let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    let held = gate.clone();
    boss.work("q", slow_polling(), move |jobs| {
        let held = held.clone();
        async move {
            drop(held.acquire().await);
            match jobs[0].data()["fail"].as_bool() {
                Some(true) => Err("boom".into()),
                _ => Ok(Value::Null),
            }
        }
    })
    .await
    .unwrap();
    for n in 0..5 {
        boss.send("q", json!({"fail": n == 0})).await.unwrap();
    }

    let draining = {
        let boss = boss.clone();
        tokio::spawn(async move {
            boss.drain_with(
                DrainOptions::queue("q")
                    .unwrap()
                    .timeout(Duration::from_secs(10)),
            )
            .await
        })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    gate.add_permits(10);
    let result = draining.await.unwrap().unwrap();
    assert_eq!(
        (
            result.processed,
            result.failed,
            result.timed_out
        ),
        (5, 1, false)
    );
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn follows_a_flow_to_its_end() {
    let boss = common::fresh_boss("drain_flow").await;
    for name in ["a", "b"] {
        boss.create_queue(
            name,
            QueueOptions::builder().build().unwrap(),
        )
        .await
        .unwrap();
        boss.work(name, slow_polling(), |_| async {
            Ok(Value::Null)
        })
        .await
        .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    boss.flow(vec![
        FlowJob::new("first", "a"),
        FlowJob::new("second", "b").depends_on(["first"]),
    ])
    .await
    .unwrap();

    let result = boss
        .drain_with(DrainOptions::default().timeout(Duration::from_secs(10)))
        .await
        .unwrap();
    assert_eq!(result.processed, 2);
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn reports_a_timeout() {
    let boss = boss_with_queue("drain_timeout").await;
    boss.work("q", slow_polling(), |_| async {
        tokio::time::sleep(Duration::from_secs(3)).await;
        Ok(Value::Null)
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    boss.send("q", None).await.unwrap();

    let result = boss
        .drain_with(
            DrainOptions::queue("q")
                .unwrap()
                .timeout(Duration::from_millis(500)),
        )
        .await
        .unwrap();
    assert!(result.timed_out);
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn with_no_workers_returns_at_once() {
    let boss = boss_with_queue("drain_none").await;
    let result = boss
        .drain_with(DrainOptions::queue("q").unwrap())
        .await
        .unwrap();
    assert_eq!(result, pg_boss::DrainResult::default());
}

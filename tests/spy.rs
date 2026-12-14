mod common;

use pg_boss::{QueueOptions, SendOptions, SpyState, WorkOptions};
use serde_json::{Value, json};

async fn spied(schema: &str) -> pg_boss::PgBoss {
    let boss = common::fresh_boss_with(schema, |builder| {
        builder.enable_spies(true)
    })
    .await;
    boss.create_queue(
        "q",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    boss
}

#[tokio::test]
async fn spies_need_enabling() {
    let boss = common::fresh_boss("spy_off").await;
    assert!(boss.get_spy("q").is_err());
}

#[tokio::test]
async fn a_spy_follows_a_job_from_send_to_completion() {
    let boss = spied("spy_complete").await;
    let spy = boss.get_spy("q").unwrap();
    boss.work("q", WorkOptions::default(), |_| async {
        Ok(json!({"done": true}))
    })
    .await
    .unwrap();
    let id = boss
        .send(
            "q",
            json!({"n": 7}),
            SendOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();

    let created = spy
        .wait_for_job(|data| data["n"] == 7, SpyState::Created)
        .await
        .unwrap();
    assert_eq!(created.id, id);
    let done = spy
        .wait_for_job_with_id(id, SpyState::Completed)
        .await
        .unwrap();
    assert_eq!(done.output, Some(json!({"done": true})));
    assert!(
        spy.wait_for_job_with_id(id, SpyState::Active)
            .await
            .is_some()
    );
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn a_spy_sees_failure_only_once_retries_are_spent() {
    let boss = spied("spy_fail").await;
    let spy = boss.get_spy("q").unwrap();
    boss.work("q", WorkOptions::default(), |_| async {
        Err::<Value, _>("boom".into())
    })
    .await
    .unwrap();
    let options = SendOptions::builder()
        .retry_limit(1)
        .retry_delay(std::time::Duration::ZERO)
        .build()
        .unwrap();
    let id = boss.send("q", None, options).await.unwrap().unwrap();

    let failed = spy
        .wait_for_job_with_id(id, SpyState::Failed)
        .await
        .unwrap();
    assert_eq!(
        failed.output.unwrap()["message"],
        "boom"
    );
    let details = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(details.job().retry_count(), 1);
    boss.stop().await.unwrap();
}

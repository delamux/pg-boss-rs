mod common;

use std::time::Duration;

use pg_boss::{JobState, PgBoss, QueueOptions, SendOptions, WorkOptions};
use serde_json::{Value, json};

async fn boss_with_queue(schema: &str) -> PgBoss {
    let boss = common::fresh_boss(schema).await;
    boss.create_queue(
        "q",
        QueueOptions::builder().retry_limit(0).build().unwrap(),
    )
    .await
    .unwrap();
    common::execute(
        &common::pool().await,
        format!("CREATE TABLE {schema}.ledger (note text NOT NULL)"),
    )
    .await;
    boss
}

async fn ledger(schema: &str) -> Vec<String> {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT note FROM {schema}.ledger ORDER BY note"
    )))
    .fetch_all(&common::pool().await)
    .await
    .unwrap()
}

#[tokio::test]
async fn commits_the_handler_writes_with_the_completion() {
    let schema = "tx_commit";
    let boss = boss_with_queue(schema).await;
    let id = boss
        .send(
            "q",
            json!({"note": "paid"}),
            SendOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    boss.work_transactional(
        "q",
        WorkOptions::default(),
        move |jobs, mut tx| async move {
            let note = jobs[0].data()["note"]
                .as_str()
                .unwrap_or_default()
                .to_string();
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO {schema}.ledger VALUES ($1)"
            )))
            .bind(note)
            .execute(&mut *tx)
            .await?;
            Ok((tx, json!({"written": true})))
        },
    )
    .await
    .unwrap();

    boss.drain(Some("q"), Some(Duration::from_secs(10)))
        .await
        .unwrap();
    boss.stop().await.unwrap();
    assert_eq!(ledger(schema).await, vec!["paid"]);
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Completed);
    assert_eq!(
        job.output(),
        Some(&json!({"written": true}))
    );
}

#[tokio::test]
async fn an_error_rolls_the_writes_back_and_fails_the_job() {
    let schema = "tx_rollback";
    let boss = boss_with_queue(schema).await;
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    boss.work_transactional(
        "q",
        WorkOptions::default(),
        move |_jobs, mut tx| async move {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO {schema}.ledger VALUES ('ghost')"
            )))
            .execute(&mut *tx)
            .await?;
            Err::<(pg_boss::JobTransaction, Value), _>("refused".into())
        },
    )
    .await
    .unwrap();

    let result = boss
        .drain(Some("q"), Some(Duration::from_secs(10)))
        .await
        .unwrap();
    boss.stop().await.unwrap();
    assert_eq!(result.failed, 1);
    assert!(ledger(schema).await.is_empty());
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Failed);
    assert_eq!(
        job.output().unwrap()["message"],
        json!("refused")
    );
}

#[tokio::test]
async fn a_claim_lost_before_completion_rolls_the_writes_back() {
    let schema = "tx_claim_lost";
    let boss = boss_with_queue(schema).await;
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    let canceller = boss.clone();
    boss.work_transactional(
        "q",
        WorkOptions::default(),
        move |jobs, mut tx| {
            let canceller = canceller.clone();
            async move {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "INSERT INTO {schema}.ledger VALUES ('lost')"
                )))
                .execute(&mut *tx)
                .await?;
                canceller.cancel("q", &[jobs[0].id()]).await?;
                Ok((tx, Value::Null))
            }
        },
    )
    .await
    .unwrap();

    let cancelled = common::eventually(Duration::from_secs(5), || async {
        boss.get_job_by_id("q", id)
            .await
            .unwrap()
            .is_some_and(|job| job.state() == JobState::Cancelled)
    })
    .await;
    assert!(cancelled);
    tokio::time::sleep(Duration::from_millis(300)).await;
    boss.stop().await.unwrap();
    assert!(ledger(schema).await.is_empty());
}

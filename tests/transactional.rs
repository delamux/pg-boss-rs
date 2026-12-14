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

async fn insert_ledger(schema: &str, note: &str, tx: &mut pg_boss::JobTransaction) {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {schema}.ledger VALUES ($1)"
    )))
    .bind(note.to_string())
    .execute(&mut **tx)
    .await
    .unwrap();
}

#[tokio::test]
async fn a_job_the_handler_completes_itself_keeps_its_output() {
    let schema = "tx_self_complete";
    let boss = boss_with_queue(schema).await;
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    let handle = boss.clone();
    boss.work_transactional(
        "q",
        WorkOptions::default(),
        move |jobs, mut tx| {
            let boss = handle.clone();
            async move {
                insert_ledger(schema, "self", &mut tx).await;
                let response = boss
                    .on(&mut tx)
                    .complete(
                        "q",
                        jobs[0].id(),
                        json!({"settled_by": "handler"}),
                    )
                    .await?;
                assert_eq!(response.affected, 1);
                Ok((tx, json!({"settled_by": "worker"})))
            }
        },
    )
    .await
    .unwrap();

    let result = boss
        .drain(Some("q"), Some(Duration::from_secs(10)))
        .await
        .unwrap();
    boss.stop().await.unwrap();
    assert_eq!(result.failed, 0);
    assert_eq!(ledger(schema).await, vec!["self"]);
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Completed);
    assert_eq!(
        job.output(),
        Some(&json!({"settled_by": "handler"}))
    );
}

#[tokio::test]
async fn a_job_the_handler_fails_itself_stays_failed_and_the_writes_commit() {
    let schema = "tx_self_fail";
    let boss = boss_with_queue(schema).await;
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    let handle = boss.clone();
    boss.work_transactional(
        "q",
        WorkOptions::default(),
        move |jobs, mut tx| {
            let boss = handle.clone();
            async move {
                insert_ledger(schema, "failed", &mut tx).await;
                boss.on(&mut tx)
                    .fail(
                        "q",
                        &jobs[0],
                        json!({"reason": "declined"}),
                    )
                    .await?;
                Ok((tx, Value::Null))
            }
        },
    )
    .await
    .unwrap();

    boss.drain(Some("q"), Some(Duration::from_secs(10)))
        .await
        .unwrap();
    boss.stop().await.unwrap();
    assert_eq!(ledger(schema).await, vec!["failed"]);
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Failed);
    assert_eq!(
        job.output(),
        Some(&json!({"reason": "declined"}))
    );
}

#[tokio::test]
async fn a_job_the_handler_cancels_or_deletes_itself_is_left_alone() {
    let schema = "tx_self_cancel";
    let boss = boss_with_queue(schema).await;
    let ids: Vec<_> = send_jobs(&boss, 2).await;
    let handle = boss.clone();
    boss.work_transactional(
        "q",
        WorkOptions::builder().batch_size(2).build().unwrap(),
        move |jobs, mut tx| {
            let boss = handle.clone();
            async move {
                insert_ledger(schema, "batch", &mut tx).await;
                let mut scoped = boss.on(&mut tx);
                scoped.cancel("q", jobs[0].id()).await?;
                scoped.delete_job("q", jobs[1].id()).await?;
                Ok((tx, Value::Null))
            }
        },
    )
    .await
    .unwrap();

    let result = boss
        .drain(Some("q"), Some(Duration::from_secs(10)))
        .await
        .unwrap();
    boss.stop().await.unwrap();
    assert_eq!(result.failed, 0);
    assert_eq!(ledger(schema).await, vec!["batch"]);
    let mut states = Vec::new();
    for id in &ids {
        states.push(
            boss.get_job_by_id("q", *id)
                .await
                .unwrap()
                .map(|job| job.state()),
        );
    }
    states.sort_by_key(Option::is_some);
    assert_eq!(
        states,
        vec![None, Some(JobState::Cancelled)]
    );
}

#[tokio::test]
async fn a_handler_settling_part_of_its_batch_first_still_commits() {
    let schema = "tx_self_partial";
    let boss = boss_with_queue(schema).await;
    let ids = send_jobs(&boss, 2).await;
    let handle = boss.clone();
    boss.work_transactional(
        "q",
        WorkOptions::builder().batch_size(2).build().unwrap(),
        move |jobs, mut tx| {
            let boss = handle.clone();
            async move {
                insert_ledger(schema, "partial", &mut tx).await;
                let mut scoped = boss.on(&mut tx);
                let cancelled = scoped.cancel("q", jobs[0].id()).await?;
                let all: Vec<_> = jobs.iter().map(pg_boss::Job::id).collect();
                let completed = scoped.complete("q", all, None).await?;
                assert_eq!(
                    (
                        cancelled.affected,
                        completed.affected,
                        completed.requested
                    ),
                    (1, 1, 2)
                );
                Ok((tx, Value::Null))
            }
        },
    )
    .await
    .unwrap();

    boss.drain(Some("q"), Some(Duration::from_secs(10)))
        .await
        .unwrap();
    boss.stop().await.unwrap();
    assert_eq!(ledger(schema).await, vec!["partial"]);
    let mut states = Vec::new();
    for id in &ids {
        states.push(boss.get_job_by_id("q", *id).await.unwrap().unwrap().state());
    }
    states.sort_by_key(|state| state.to_string());
    assert_eq!(
        states,
        vec![JobState::Cancelled, JobState::Completed]
    );
}

#[tokio::test]
async fn a_handler_settling_with_its_own_sql_is_rolled_back() {
    let schema = "tx_self_sql";
    let boss = boss_with_queue(schema).await;
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    boss.work_transactional(
        "q",
        WorkOptions::default(),
        move |jobs, mut tx| async move {
            insert_ledger(schema, "raw", &mut tx).await;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {schema}.job SET state = 'completed', completed_on = now() WHERE id = $1"
            )))
            .bind(jobs[0].id().as_uuid())
            .execute(&mut *tx)
            .await?;
            Ok((tx, Value::Null))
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
    assert!(
        job.output().unwrap()["message"]
            .as_str()
            .unwrap()
            .contains("settled the job with SQL of its own")
    );
}

#[tokio::test]
async fn a_stale_handler_settling_its_job_by_id_leaves_the_newer_attempt_alone() {
    let schema = "tx_self_stale";
    let boss = boss_with_queue(schema).await;
    let options = SendOptions::builder()
        .retry_limit(5)
        .retry_delay(Duration::ZERO)
        .build()
        .unwrap();
    let id = boss.send("q", None, options).await.unwrap().unwrap();
    let entered = std::sync::Arc::new(tokio::sync::Notify::new());
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let settled = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(
        u64::MAX,
    ));
    let handle = boss.clone();
    let (entered_tx, release_rx, settled_tx) = (
        entered.clone(),
        release.clone(),
        settled.clone(),
    );
    boss.work_transactional(
        "q",
        WorkOptions::default(),
        move |jobs, mut tx| {
            let (boss, entered, release, settled) = (
                handle.clone(),
                entered_tx.clone(),
                release_rx.clone(),
                settled_tx.clone(),
            );
            async move {
                entered.notify_one();
                release.notified().await;
                insert_ledger(schema, "stale", &mut tx).await;
                let response = boss
                    .on(&mut tx)
                    .complete(
                        "q",
                        jobs[0].id(),
                        json!({"by": "stale"}),
                    )
                    .await?;
                settled.store(
                    response.affected,
                    std::sync::atomic::Ordering::SeqCst,
                );
                Ok((tx, Value::Null))
            }
        },
    )
    .await
    .unwrap();

    entered.notified().await;
    boss.fail(
        "q",
        id,
        json!({"message": "claim taken away"}),
    )
    .await
    .unwrap();
    let newer = boss
        .fetch("q", pg_boss::FetchOptions::default())
        .await
        .unwrap();
    assert_eq!(newer.len(), 1);
    assert_eq!(newer[0].retry_count(), 1);
    release.notify_one();

    let rolled_back = common::eventually(Duration::from_secs(5), || async {
        boss.get_job_by_id("q", id)
            .await
            .unwrap()
            .is_some_and(|job| job.job().retry_count() == 1 && job.state() == JobState::Active)
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    boss.stop().await.unwrap();
    assert!(rolled_back);
    // Fenced to the attempt the batch was fetched at, the handler's settle by id misses the newer one.
    assert_eq!(
        settled.load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    assert!(ledger(schema).await.is_empty());
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Active);
    assert_ne!(
        job.output(),
        Some(&json!({"by": "stale"}))
    );
}

async fn send_jobs(boss: &PgBoss, count: usize) -> Vec<pg_boss::JobId> {
    let mut ids = Vec::new();
    for seq in 0..count {
        ids.push(
            boss.send(
                "q",
                json!({"seq": seq}),
                SendOptions::default(),
            )
            .await
            .unwrap()
            .unwrap(),
        );
    }
    ids
}

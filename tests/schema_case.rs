//! Schema names beyond lower-case bare identifiers: a quoted name is used verbatim, a bare
//! mixed-case one is folded to lower case, the way pg-boss reads its `schema` option.

mod common;

use pg_boss::{
    FetchOptions, PgBoss, QueueOptions, ScheduleOptions, SchemaName, SendOptions,
    admin::SchemaAdmin,
};
use serde_json::json;
use sqlx::PgPool;

async fn namespaces_like(pool: &PgPool, pattern: &str) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT nspname::text FROM pg_namespace WHERE lower(nspname) LIKE lower($1) ORDER BY 1",
    )
    .bind(pattern)
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn sends_works_and_completes(boss: &PgBoss, queue: &str, options: QueueOptions) {
    boss.create_queue(queue, options).await.unwrap();
    boss.send(
        queue,
        json!({"n": 1}),
        SendOptions::default(),
    )
    .await
    .unwrap();
    let jobs = boss.fetch(queue, FetchOptions::default()).await.unwrap();
    assert_eq!(jobs.len(), 1);
    boss.complete(queue, jobs[0].id(), None).await.unwrap();
}

#[tokio::test]
async fn a_quoted_mixed_case_schema_runs_every_operation() {
    let boss = common::fresh_boss("\"PgBoss_Quoted\"").await;
    assert_eq!(
        namespaces_like(boss.pool(), "pgboss_quoted").await,
        vec!["PgBoss_Quoted"]
    );
    sends_works_and_completes(&boss, "plain", QueueOptions::default()).await;
    sends_works_and_completes(
        &boss,
        "split",
        QueueOptions::builder().partition(true).build().unwrap(),
    )
    .await;
    boss.schedule(
        "plain",
        "* * * * *",
        json!({"tick": true}),
        ScheduleOptions::default(),
    )
    .await
    .unwrap();
    common::execute(
        boss.pool(),
        "UPDATE \"PgBoss_Quoted\".schedule SET sent_on = now() - interval '90 seconds'; \
         UPDATE \"PgBoss_Quoted\".version SET cron_on = NULL"
            .to_string(),
    )
    .await;
    boss.run_cron().await.unwrap();
    let scheduled = boss.fetch("plain", FetchOptions::default()).await.unwrap();
    assert_eq!(scheduled.len(), 1);
    boss.supervise().await.unwrap();
    let report = boss.detect_schema_drift().await.unwrap();
    assert!(report.is_ok(), "{report:#?}");
}

#[tokio::test]
async fn a_quoted_mixed_case_schema_rolls_back_and_migrates_again() {
    let pool = common::pool().await;
    common::drop_schema(&pool, "\"PgBoss_Admin\"").await;
    let admin = SchemaAdmin::new(
        pool.clone(),
        SchemaName::try_from("\"PgBoss_Admin\"").unwrap(),
    );
    admin.create().await.unwrap();
    let latest = admin.installed_version().await.unwrap().unwrap();
    admin.rollback(latest).await.unwrap();
    assert_eq!(
        admin.installed_version().await.unwrap(),
        Some(latest - 1)
    );
    admin.migrate(latest - 1).await.unwrap().unwrap();
    assert_eq!(
        admin.installed_version().await.unwrap(),
        Some(latest)
    );
}

#[tokio::test]
async fn a_bare_mixed_case_schema_is_the_lower_case_schema() {
    let boss = common::fresh_boss("PgBoss_Bare").await;
    assert_eq!(
        namespaces_like(boss.pool(), "pgboss_bare").await,
        vec!["pgboss_bare"]
    );
    boss.create_queue("q", QueueOptions::default())
        .await
        .unwrap();
    boss.send(
        "q",
        json!({"n": 1}),
        SendOptions::default(),
    )
    .await
    .unwrap();
    let lower = common::another_boss("pgboss_bare", |builder| builder).await;
    let jobs = lower.fetch("q", FetchOptions::default()).await.unwrap();
    assert_eq!(jobs.len(), 1);
    boss.supervise().await.unwrap();
    let report = boss.detect_schema_drift().await.unwrap();
    assert!(report.is_ok(), "{report:#?}");
}

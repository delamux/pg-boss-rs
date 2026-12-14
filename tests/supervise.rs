mod common;

use std::time::Duration;

use pg_boss::{FetchOptions, JobState, PgBoss, QueueOptions, SendOptions};
use serde_json::json;
use uuid::Uuid;

async fn execute(boss: &PgBoss, sql: String) {
    common::execute(boss.pool(), sql).await;
}

async fn state_of(boss: &PgBoss, id: Uuid) -> Option<JobState> {
    boss.get_job_by_id("q", id)
        .await
        .unwrap()
        .map(|job| job.state())
}

fn quick_monitor(builder: pg_boss::PgBossBuilder) -> pg_boss::PgBossBuilder {
    builder
        .monitor_interval(Duration::from_secs(1))
        .maintenance_interval(Duration::from_secs(1))
}

#[tokio::test]
async fn fails_jobs_that_ran_past_their_expiration() {
    let boss = common::fresh_boss_with("supervise_expire", quick_monitor).await;
    let options = QueueOptions::builder().retry_limit(0).build().unwrap();
    boss.create_queue("q", options).await.unwrap();
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    boss.fetch("q", FetchOptions::default()).await.unwrap();
    execute(
        &boss,
        format!("UPDATE supervise_expire.job SET started_on = now() - interval '1 hour' WHERE id = '{id}'"),
    )
    .await;
    boss.supervise().await.unwrap();
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Failed);
    assert_eq!(
        job.output(),
        Some(&json!({"value": {"message": "job timed out"}}))
    );
}

#[tokio::test]
async fn retries_jobs_whose_heartbeat_stopped() {
    let boss = common::fresh_boss_with("supervise_heartbeat", quick_monitor).await;
    let options = QueueOptions::builder()
        .retry_limit(1)
        .heartbeat(Duration::from_secs(10))
        .build()
        .unwrap();
    boss.create_queue("q", options).await.unwrap();
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    boss.fetch("q", FetchOptions::default()).await.unwrap();
    execute(
        &boss,
        format!("UPDATE supervise_heartbeat.job SET heartbeat_on = now() - interval '1 minute' WHERE id = '{id}'"),
    )
    .await;
    boss.supervise().await.unwrap();
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Retry);
    assert_eq!(
        job.output(),
        Some(&json!({"value": {"message": "job heartbeat timeout"}}))
    );
}

#[tokio::test]
async fn leaves_running_jobs_alone() {
    let boss = common::fresh_boss_with("supervise_running", quick_monitor).await;
    boss.create_queue(
        "q",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    boss.fetch("q", FetchOptions::default()).await.unwrap();
    boss.supervise().await.unwrap();
    assert_eq!(
        state_of(&boss, id).await,
        Some(JobState::Active)
    );
}

#[tokio::test]
async fn counts_the_jobs_of_each_queue() {
    let boss = common::fresh_boss_with("supervise_counts", quick_monitor).await;
    boss.create_queue(
        "q",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    for _ in 0..3 {
        boss.send("q", None, SendOptions::default()).await.unwrap();
    }
    boss.send_after(
        "q",
        None,
        SendOptions::default(),
        pg_boss::StartAfter::Delay(Duration::from_secs(3600)),
    )
    .await
    .unwrap();
    boss.fetch("q", FetchOptions::default()).await.unwrap();
    boss.supervise().await.unwrap();
    let counts = boss.get_queue("q").await.unwrap().unwrap().counts();
    assert_eq!(counts.queued, 3);
    assert_eq!(counts.ready, 2);
    assert_eq!(counts.deferred, 1);
    assert_eq!(counts.active, 1);
    assert_eq!(counts.total, 4);
}

#[tokio::test]
async fn deletes_finished_jobs_after_their_deletion_time() {
    let boss = common::fresh_boss_with("supervise_delete", quick_monitor).await;
    let options = QueueOptions::builder()
        .delete_after(Duration::from_secs(60))
        .build()
        .unwrap();
    boss.create_queue("q", options).await.unwrap();
    let old = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    let recent = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    boss.fetch(
        "q",
        FetchOptions::builder().batch_size(2).build().unwrap(),
    )
    .await
    .unwrap();
    boss.complete("q", &[old, recent], None).await.unwrap();
    execute(
        &boss,
        format!("UPDATE supervise_delete.job SET completed_on = now() - interval '1 hour' WHERE id = '{old}'"),
    )
    .await;
    boss.supervise().await.unwrap();
    assert_eq!(state_of(&boss, old).await, None);
    assert_eq!(
        state_of(&boss, recent).await,
        Some(JobState::Completed)
    );
}

#[tokio::test]
async fn deletes_waiting_jobs_past_their_retention() {
    let boss = common::fresh_boss_with("supervise_retention", quick_monitor).await;
    boss.create_queue(
        "q",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    let stale = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    let fresh = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    execute(
        &boss,
        format!("UPDATE supervise_retention.job SET keep_until = now() - interval '1 second' WHERE id = '{stale}'"),
    )
    .await;
    boss.supervise().await.unwrap();
    assert_eq!(state_of(&boss, stale).await, None);
    assert_eq!(
        state_of(&boss, fresh).await,
        Some(JobState::Created)
    );
}

#[tokio::test]
async fn the_background_supervisor_runs_on_start() {
    let boss = common::fresh_boss_with("supervise_background", |builder| {
        quick_monitor(builder)
            .supervise(true)
            .supervise_interval(Duration::from_secs(1))
    })
    .await;
    boss.create_queue(
        "q",
        QueueOptions::builder().retry_limit(0).build().unwrap(),
    )
    .await
    .unwrap();
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    boss.fetch("q", FetchOptions::default()).await.unwrap();
    execute(
        &boss,
        format!("UPDATE supervise_background.job SET started_on = now() - interval '1 hour' WHERE id = '{id}'"),
    )
    .await;
    let failed = common::eventually(Duration::from_secs(5), || async {
        state_of(&boss, id).await == Some(JobState::Failed)
    })
    .await;
    assert!(failed);
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn a_client_names_and_sizes_the_pool_it_opens() {
    let url = common::database_url();
    let boss = pg_boss::PgBoss::builder()
        .connection_string(url.clone())
        .max_connections(2)
        .build()
        .unwrap();
    let named: String = sqlx::query_scalar("SELECT current_setting('application_name')")
        .fetch_one(boss.pool())
        .await
        .unwrap();
    assert_eq!(
        (
            named.as_str(),
            boss.pool().options().get_max_connections()
        ),
        ("pgboss", 2)
    );

    let custom = pg_boss::PgBoss::builder()
        .connection_string(url)
        .application_name("billing")
        .build()
        .unwrap();
    let named: String = sqlx::query_scalar("SELECT current_setting('application_name')")
        .fetch_one(custom.pool())
        .await
        .unwrap();
    assert_eq!(named, "billing");
}

#[tokio::test]
async fn an_install_beside_a_case_variant_is_refused_unless_allowed() {
    let pool = common::pool().await;
    common::execute(
        &pool,
        r#"DROP SCHEMA IF EXISTS "CaseVariant" CASCADE"#.into(),
    )
    .await;
    common::execute(
        &pool,
        "DROP SCHEMA IF EXISTS casevariant CASCADE".into(),
    )
    .await;
    common::execute(
        &pool,
        r#"CREATE SCHEMA "CaseVariant"; CREATE TABLE "CaseVariant".version (version int)"#.into(),
    )
    .await;

    let refused = pg_boss::PgBoss::builder()
        .pool(pool.clone())
        .schema("casevariant")
        .supervise(false)
        .schedule(false)
        .build()
        .unwrap();
    assert!(matches!(
        refused.start().await,
        Err(pg_boss::Error::SchemaCaseVariant { .. })
    ));

    let allowed = pg_boss::PgBoss::builder()
        .pool(pool.clone())
        .schema("casevariant")
        .supervise(false)
        .schedule(false)
        .allow_schema_case_variant(true)
        .build()
        .unwrap();
    allowed.start().await.unwrap();
    allowed.stop().await.unwrap();
    common::execute(
        &pool,
        r#"DROP SCHEMA "CaseVariant" CASCADE"#.into(),
    )
    .await;
}

#[tokio::test]
async fn without_create_schema_the_schema_must_exist() {
    let pool = common::pool().await;
    common::drop_schema(&pool, "no_create").await;
    let boss = || {
        pg_boss::PgBoss::builder()
            .pool(pool.clone())
            .schema("no_create")
            .supervise(false)
            .schedule(false)
            .create_schema(false)
            .build()
            .unwrap()
    };
    assert!(boss().start().await.is_err());
    common::execute(&pool, "CREATE SCHEMA no_create".into()).await;
    let installed = boss();
    installed.start().await.unwrap();
    installed.stop().await.unwrap();
}

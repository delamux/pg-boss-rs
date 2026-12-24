//! pg-boss 12.42.0 on Node.js and pg-boss-rs on one database: jobs, retries, dead letters,
//! schedules and migrations crossing from one library to the other.
//!
//! Needs Node and the pinned pg-boss beside Postgres: run `npm ci --prefix tests/node` once.

mod common;

use std::{process::Command, time::Duration};

use pg_boss::{
    BamStatus, FetchOptions, HandlerError, JobId, JobState, Permanent, PgBoss, QueueOptions,
    ScheduleOptions, SchemaName, SendOptions, Unavailable, WorkOptions, admin::SchemaAdmin,
};
use serde_json::{Value, json};

const NODE_SCRIPT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/node/interop.mjs"
);
const NODE_PG_BOSS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/node/node_modules/pg-boss"
);
const NODE_SETUP: &str =
    "these tests need Node and the pinned pg-boss: run `npm ci --prefix tests/node`";
const BAM_PATIENCE: Duration = Duration::from_secs(30);
/// The shortest BAM interval the builder accepts.
const BAM_SHORTEST_INTERVAL: Duration = Duration::from_secs(10);
/// pg-boss's BAM_LIVENESS_GRACE_SECONDS: how long an in_progress BAM row is trusted to be running.
const BAM_GRACE_SECONDS: u32 = 5 * 60;
const OLDEST_MIGRATABLE: i32 = 25;

/// Runs one action of `tests/node/interop.mjs` and returns what it printed.
async fn node(action: &'static str, schema: &str, arguments: Value) -> Value {
    let schema = schema.to_string();
    assert!(
        std::path::Path::new(NODE_PG_BOSS).is_dir(),
        "{NODE_SETUP}"
    );
    tokio::task::spawn_blocking(move || {
        let run = Command::new("node")
            .arg(NODE_SCRIPT)
            .arg(action)
            .arg(&schema)
            .arg(arguments.to_string())
            .env(
                "PGBOSS_TEST_URL",
                common::database_url(),
            )
            .output()
            .expect(NODE_SETUP);
        assert!(
            run.status.success(),
            "node {action} failed: {}",
            String::from_utf8_lossy(&run.stderr)
        );
        serde_json::from_slice(&run.stdout).expect("node prints JSON")
    })
    .await
    .unwrap()
}

/// A schema pg-boss on Node installed, with a queue `q`.
async fn installed_by_node(schema: &str) {
    common::drop_schema(&common::pool().await, schema).await;
    node("start", schema, json!({})).await;
    node(
        "createQueue",
        schema,
        json!({"name": "q"}),
    )
    .await;
}

async fn installed_by_rust(schema: &str, options: QueueOptions) -> PgBoss {
    let boss = common::fresh_boss(schema).await;
    boss.create_queue("q", options).await.unwrap();
    boss
}

async fn send(boss: &PgBoss, data: Value) -> JobId {
    boss.send("q", data, SendOptions::default())
        .await
        .unwrap()
        .unwrap()
}

fn quick_polling() -> WorkOptions {
    WorkOptions::builder()
        .polling_interval(Duration::from_millis(500))
        .build()
        .unwrap()
}

/// Moves every schedule's cursor back and frees the cron claim, so the next pass sends.
async fn rewind_schedules(boss: &PgBoss) {
    let schema = boss.schema();
    common::execute(
        boss.pool(),
        format!("UPDATE {schema}.schedule SET sent_on = now() - interval '90 seconds'; UPDATE {schema}.version SET cron_on = NULL"),
    )
    .await;
}

#[tokio::test]
async fn rust_works_jobs_node_sent_on_a_schema_node_installed() {
    let schema = "interop_node_sends";
    installed_by_node(schema).await;
    let id = node(
        "send",
        schema,
        json!({"name": "q", "data": {"n": 1}}),
    )
    .await;
    let id: JobId = id.as_str().unwrap().parse().unwrap();
    let boss = common::another_boss(schema, |builder| builder).await;
    boss.work("q", quick_polling(), |jobs| async move {
        Ok::<Value, HandlerError>(json!({"by": "rust", "n": jobs[0].data()["n"]}))
    })
    .await
    .unwrap();
    assert!(common::reaches(&boss, id, JobState::Completed).await);
    let job = node(
        "job",
        schema,
        json!({"name": "q", "id": id.to_string()}),
    )
    .await;
    assert_eq!(job["state"], "completed");
    assert_eq!(
        job["output"],
        json!({"by": "rust", "n": 1})
    );
    boss.stop().await.unwrap();
    let report = boss.detect_schema_drift().await.unwrap();
    assert!(report.is_ok(), "{report:#?}");
}

#[tokio::test]
async fn node_works_jobs_rust_sent_on_a_schema_rust_installed() {
    let schema = "interop_rust_sends";
    let boss = installed_by_rust(schema, QueueOptions::default()).await;
    let id = send(&boss, json!({"n": 2})).await;
    let worked = node(
        "work",
        schema,
        json!({"name": "q", "count": 1, "output": {"by": "node"}}),
    )
    .await;
    assert_eq!(worked, json!([{"n": 2}]));
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Completed);
    assert_eq!(
        job.output(),
        Some(&json!({"by": "node"}))
    );
}

#[tokio::test]
async fn rust_retries_a_job_node_failed() {
    let schema = "interop_retry";
    let options = QueueOptions::builder()
        .retry_limit(2)
        .retry_delay(Duration::ZERO)
        .build()
        .unwrap();
    let boss = installed_by_rust(schema, options).await;
    let id = send(&boss, json!({"n": 3})).await;
    node(
        "fetchAndFail",
        schema,
        json!({"name": "q", "error": {"message": "flaky"}}),
    )
    .await;
    let jobs = boss.fetch("q", FetchOptions::default()).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].id(), id);
    assert_eq!(jobs[0].retry_count(), 1);
}

#[tokio::test]
async fn node_fetches_a_job_rust_postponed_without_spending_a_retry() {
    let schema = "interop_unavailable";
    let options = QueueOptions::builder().retry_limit(1).build().unwrap();
    let boss = installed_by_rust(schema, options).await;
    let id = send(&boss, json!({"email": "welcome"})).await;
    boss.work("q", quick_polling(), |_jobs| async {
        Err::<Value, HandlerError>(
            Unavailable::new("resend is down")
                .retry_after(Duration::ZERO)
                .into(),
        )
    })
    .await
    .unwrap();
    assert!(common::reaches(&boss, id, JobState::Retry).await);
    boss.stop().await.unwrap();
    let fetched = node("fetch", schema, json!({"name": "q"})).await;
    assert_eq!(fetched[0]["id"], json!(id.to_string()));
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Active);
    assert_eq!(job.job().retry_count(), 0);
}

#[tokio::test]
async fn node_receives_a_job_rust_failed_for_good_in_its_dead_letter_queue() {
    let schema = "interop_dead_letter";
    let boss = common::fresh_boss(schema).await;
    boss.create_queue("dlq", QueueOptions::default())
        .await
        .unwrap();
    let options = QueueOptions::builder()
        .retry_limit(5)
        .dead_letter("dlq")
        .build()
        .unwrap();
    boss.create_queue("q", options).await.unwrap();
    let id = send(&boss, json!({"card": "declined"})).await;
    boss.work("q", quick_polling(), |_jobs| async {
        Err::<Value, HandlerError>(Permanent::new("card declined").into())
    })
    .await
    .unwrap();
    assert!(common::reaches(&boss, id, JobState::Failed).await);
    let dead = node("fetch", schema, json!({"name": "dlq"})).await;
    assert_eq!(
        dead[0]["data"],
        json!({"card": "declined"})
    );
}

#[tokio::test]
async fn node_runs_a_schedule_rust_created() {
    let schema = "interop_rust_schedules";
    let boss = installed_by_rust(schema, QueueOptions::default()).await;
    boss.schedule(
        "q",
        "* * * * *",
        Some(json!({"from": "rust"})),
        ScheduleOptions::default(),
    )
    .await
    .unwrap();
    let listed = node("schedules", schema, json!({})).await;
    assert_eq!(listed[0]["cron"], "* * * * *");
    assert_eq!(
        listed[0]["data"],
        json!({"from": "rust"})
    );
    rewind_schedules(&boss).await;
    node("cron", schema, json!({"name": "q"})).await;
    let jobs = boss.fetch("q", FetchOptions::default()).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].data(), &json!({"from": "rust"}));
}

#[tokio::test]
async fn rust_runs_a_schedule_node_created() {
    let schema = "interop_node_schedules";
    installed_by_node(schema).await;
    node(
        "schedule",
        schema,
        json!({"name": "q", "cron": "* * * * *", "data": {"from": "node"}, "options": {"tz": "Europe/Madrid"}}),
    )
    .await;
    let boss = common::another_boss(schema, |builder| builder).await;
    let schedules = boss.get_schedules(None, None, None).await.unwrap();
    assert_eq!(schedules.len(), 1);
    assert_eq!(schedules[0].timezone(), "Europe/Madrid");
    rewind_schedules(&boss).await;
    boss.run_cron().await.unwrap();
    let jobs = boss.fetch("q", FetchOptions::default()).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].data(), &json!({"from": "node"}));
}

#[tokio::test]
async fn node_migrates_a_schema_rust_rolled_back_and_rust_works_on_it() {
    let schema = "interop_migrations";
    let pool = common::pool().await;
    common::drop_schema(&pool, schema).await;
    let admin = SchemaAdmin::new(
        pool.clone(),
        SchemaName::try_from(schema).unwrap(),
    );
    admin.create().await.unwrap();
    let latest = admin.installed_version().await.unwrap().unwrap();
    for version in (OLDEST_MIGRATABLE + 1..=latest).rev() {
        admin.rollback(version).await.unwrap();
    }
    assert_eq!(
        admin.installed_version().await.unwrap(),
        Some(OLDEST_MIGRATABLE)
    );
    node("start", schema, json!({})).await;
    assert_eq!(
        admin.installed_version().await.unwrap(),
        Some(latest)
    );
    // Node stopped with this interval's BAM turn claimed; free it so Rust need not wait a minute.
    common::execute(
        &pool,
        format!("UPDATE {schema}.version SET bam_on = NULL"),
    )
    .await;
    // A stop that lands mid-build abandons it: the server finishes the index, but the row stays
    // in_progress and, by pg-boss's design, holds the queue until its grace window has passed.
    // Age it past that window so Rust reclaims it, once the liveness check sees no build. A BAM
    // pass claims pending rows first and then only pending ones, so the reclaim lands on the next
    // pass: the shortest interval brings it within the test's patience.
    common::execute(
        &pool,
        format!(
            "UPDATE {schema}.bam SET started_on = started_on - interval '{BAM_GRACE_SECONDS} seconds'
             WHERE status = 'in_progress'"
        ),
    )
    .await;
    let boss = common::another_boss(schema, |builder| {
        builder.bam_interval(BAM_SHORTEST_INTERVAL)
    })
    .await;
    assert!(
        common::eventually(BAM_PATIENCE, || async {
            boss.get_bam_status()
                .await
                .unwrap()
                .iter()
                .all(|summary| summary.status == BamStatus::Completed)
        })
        .await,
        "rust finishes the index builds node left behind"
    );
    let report = boss.detect_schema_drift().await.unwrap();
    assert!(report.is_ok(), "{report:#?}");
    boss.create_queue("q", QueueOptions::default())
        .await
        .unwrap();
    send(&boss, json!({"n": 4})).await;
    assert_eq!(
        boss.fetch("q", FetchOptions::default())
            .await
            .unwrap()
            .len(),
        1
    );
}

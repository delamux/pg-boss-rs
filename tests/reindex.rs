mod common;

use pg_boss::{PgBoss, QueueOptions, ReindexOptions};

const LEFTOVER: &str = "job_common_i1_ccnew";

async fn installed(schema: &str) -> PgBoss {
    let boss = common::fresh_boss(schema).await;
    boss.create_queue(
        "q",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    boss
}

/// Leaves an invalid stub like the one an interrupted REINDEX CONCURRENTLY leaves behind.
async fn simulate_interrupted_rebuild(boss: &PgBoss, schema: &str) {
    common::execute(
        boss.pool(),
        format!(
            "CREATE INDEX {LEFTOVER} ON {schema}.job_common (name);
             UPDATE pg_index SET indisvalid = false WHERE indexrelid = '{schema}.{LEFTOVER}'::regclass"
        ),
    )
    .await;
}

fn force() -> ReindexOptions {
    ReindexOptions::builder().force(true).build().unwrap()
}

#[tokio::test]
async fn healthy_indexes_need_no_commands() {
    let boss = installed("health_reindex_healthy").await;
    assert!(boss.get_reindex_commands(None).await.unwrap().is_empty());
}

#[tokio::test]
async fn forced_commands_drop_leftovers_then_rebuild_every_job_index() {
    let schema = "health_reindex_commands";
    let boss = installed(schema).await;
    simulate_interrupted_rebuild(&boss, schema).await;

    let commands = boss.get_reindex_commands(Some(force())).await.unwrap();
    assert_eq!(
        commands[0],
        format!("DROP INDEX CONCURRENTLY IF EXISTS {schema}.\"{LEFTOVER}\"")
    );
    assert!(
        commands[1..]
            .iter()
            .all(|command| command.starts_with("REINDEX INDEX CONCURRENTLY"))
    );
    assert!(commands.contains(&format!(
        "REINDEX INDEX CONCURRENTLY {schema}.\"job_common_i1\""
    )));
    assert!(
        !commands
            .iter()
            .any(|command| command.contains("queue_pkey")),
        "only job tables"
    );
}

#[tokio::test]
async fn sparse_indexes_are_reported_by_the_thresholds() {
    let schema = "health_reindex_bloat";
    let boss = installed(schema).await;
    common::execute(
        boss.pool(),
        format!("VACUUM ANALYZE {schema}.job_common"),
    )
    .await;
    let loose = ReindexOptions::builder()
        .min_pages(0)
        .max_entries_per_page(1e9)
        .min_size_ratio(0.0)
        .build()
        .unwrap();
    let commands = boss.get_reindex_commands(Some(loose)).await.unwrap();
    assert!(
        commands.contains(&format!(
            "REINDEX INDEX CONCURRENTLY {schema}.\"job_common_i1\""
        )),
        "{commands:?}"
    );
}

#[tokio::test]
async fn a_forced_pass_rebuilds_and_clears_leftovers() {
    let schema = "health_reindex_run";
    let boss = installed(schema).await;
    simulate_interrupted_rebuild(&boss, schema).await;

    let report = boss.reindex(force()).await.unwrap();
    assert!(report.ran);
    assert!(
        report.failed.is_empty(),
        "{:?}",
        report.failed
    );
    assert!(report.rebuilt.contains(&"job_common_i1".to_string()));
    assert_eq!(
        report.dropped_leftovers,
        vec![LEFTOVER.to_string()]
    );
    assert!(boss.detect_schema_drift().await.unwrap().is_ok());
}

#[tokio::test]
async fn the_interval_is_claimed_once() {
    let boss = installed("health_reindex_claim").await;
    let options = ReindexOptions::builder().build().unwrap();
    assert!(boss.reindex(options).await.unwrap().ran);
    assert!(!boss.reindex(options).await.unwrap().ran);
}

#[tokio::test]
async fn a_configured_force_is_rejected() {
    let result = PgBoss::builder()
        .connection_string(common::database_url())
        .reindex(force())
        .build();
    assert!(result.is_err());
}

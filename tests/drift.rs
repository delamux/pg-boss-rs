mod common;

use pg_boss::{PgBoss, QueueOptions, QueuePolicy};

async fn installed(schema: &str) -> PgBoss {
    let boss = common::fresh_boss(schema).await;
    boss.create_queue(
        "plain",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    let partitioned = QueueOptions::builder()
        .policy(QueuePolicy::Singleton)
        .partition(true)
        .build()
        .unwrap();
    boss.create_queue("own-table", partitioned).await.unwrap();
    boss
}

async fn leftover_reference_schemas(boss: &PgBoss) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM pg_namespace WHERE nspname LIKE 'pgboss\\_drift\\_%'")
        .fetch_one(boss.pool())
        .await
        .unwrap()
}

#[tokio::test]
async fn a_fresh_install_does_not_drift() {
    let boss = installed("health_drift_fresh").await;
    let report = boss.detect_schema_drift().await.unwrap();
    assert!(report.is_ok(), "{report:#?}");
    assert!(
        report.extra_indexes.is_empty(),
        "{report:#?}"
    );
    assert_eq!(
        leftover_reference_schemas(&boss).await,
        0
    );
}

#[tokio::test]
async fn detects_a_dropped_index() {
    let boss = installed("health_drift_index").await;
    common::execute(
        boss.pool(),
        "DROP INDEX health_drift_index.job_common_i1".into(),
    )
    .await;
    let report = boss.detect_schema_drift().await.unwrap();
    assert!(!report.is_ok());
    let missing: Vec<&str> = report
        .missing_indexes
        .iter()
        .map(|index| index.name.as_str())
        .collect();
    assert_eq!(missing, vec!["job_common_i1"]);
    assert_eq!(
        report.missing_indexes[0].table,
        "job_common"
    );
}

#[tokio::test]
async fn detects_a_dropped_column() {
    let boss = installed("health_drift_column").await;
    common::execute(
        boss.pool(),
        "ALTER TABLE health_drift_column.queue DROP COLUMN warning_queued".into(),
    )
    .await;
    let report = boss.detect_schema_drift().await.unwrap();
    assert!(!report.is_ok());
    let queue = report
        .column_drift
        .iter()
        .find(|drift| drift.table == "queue")
        .unwrap();
    assert_eq!(
        queue.missing_columns,
        vec!["warning_queued"]
    );
}

#[tokio::test]
async fn detects_an_altered_default() {
    let boss = installed("health_drift_default").await;
    common::execute(
        boss.pool(),
        "ALTER TABLE health_drift_default.queue ALTER COLUMN deferred_count SET DEFAULT 7".into(),
    )
    .await;
    let report = boss.detect_schema_drift().await.unwrap();
    assert!(!report.is_ok());
    let queue = report
        .column_drift
        .iter()
        .find(|drift| drift.table == "queue")
        .unwrap();
    let mismatch = &queue.default_mismatches[0];
    assert_eq!(mismatch.column, "deferred_count");
    assert_eq!(mismatch.expected.as_deref(), Some("0"));
    assert_eq!(mismatch.actual.as_deref(), Some("7"));
}

#[tokio::test]
async fn detects_a_changed_function_and_an_extra_index() {
    let boss = installed("health_drift_function").await;
    common::execute(
        boss.pool(),
        "CREATE OR REPLACE FUNCTION health_drift_function.job_now() RETURNS timestamptz LANGUAGE sql STABLE AS $$ SELECT pg_catalog.now() + interval '1 hour' $$;
         CREATE INDEX mine ON health_drift_function.queue (policy)"
            .into(),
    )
    .await;
    let report = boss.detect_schema_drift().await.unwrap();
    assert!(!report.is_ok());
    assert_eq!(
        report.mismatched_functions[0].name,
        "job_now()"
    );
    assert_eq!(report.extra_indexes[0].name, "mine");
}

#[tokio::test]
async fn detects_a_detached_partition() {
    let boss = installed("health_drift_partition").await;
    let table: String = sqlx::query_scalar(
        "SELECT table_name FROM health_drift_partition.queue WHERE name = 'own-table'",
    )
    .fetch_one(boss.pool())
    .await
    .unwrap();
    common::execute(
        boss.pool(),
        format!(
            "ALTER TABLE health_drift_partition.job DETACH PARTITION health_drift_partition.{table}"
        ),
    )
    .await;
    let report = boss.detect_schema_drift().await.unwrap();
    let drift = report
        .partition_drift
        .iter()
        .find(|drift| drift.table == table)
        .unwrap();
    assert!(drift.expected.is_some());
    assert_eq!(drift.actual, None);
}

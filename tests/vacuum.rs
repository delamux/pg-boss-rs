mod common;

use pg_boss::{QueueOptions, SendOptions, WarningType, WarningsQuery};

/// A queue on a job table autovacuum skips, Postgres asking to vacuum it at the first dead row.
async fn unvacuumed(schema: &str, monitor: bool) -> pg_boss::PgBoss {
    let boss = common::fresh_boss_with(schema, |builder| {
        builder.persist_warnings(true).monitor_vacuum(monitor)
    })
    .await;
    common::execute(
        boss.pool(),
        format!(
            "ALTER TABLE {schema}.job_common SET (autovacuum_enabled = false, autovacuum_vacuum_threshold = 0, autovacuum_vacuum_scale_factor = 0)"
        ),
    )
    .await;
    boss.create_queue(
        "q",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    boss
}

/// Sends and deletes jobs, then flushes this backend's table statistics so the next read sees them.
async fn make_garbage(boss: &pg_boss::PgBoss, schema: &str, count: usize) {
    for _ in 0..count {
        boss.send("q", None, SendOptions::default()).await.unwrap();
    }
    let mut connection = boss.pool().acquire().await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {schema}.job_common; SELECT pg_stat_force_next_flush();"
    )))
    .execute(&mut *connection)
    .await
    .unwrap();
}

async fn warnings_of(boss: &pg_boss::PgBoss, kind: WarningType) -> Vec<pg_boss::PersistedWarning> {
    let query = WarningsQuery::builder().kind(kind).build().unwrap();
    boss.get_warnings(query).await.unwrap()
}

async fn stats_settle() {
    tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
}

#[tokio::test]
async fn growing_garbage_with_autovacuum_off_warns_once() {
    let schema = "vac_autovacuum";
    let boss = unvacuumed(schema, true).await;
    make_garbage(&boss, schema, 5).await;
    stats_settle().await;
    boss.supervise().await.unwrap();
    assert!(
        warnings_of(&boss, WarningType::AutovacuumDisabled)
            .await
            .is_empty()
    );

    make_garbage(&boss, schema, 5).await;
    stats_settle().await;
    boss.supervise().await.unwrap();
    let warnings = warnings_of(&boss, WarningType::AutovacuumDisabled).await;
    assert_eq!(warnings.len(), 1);
    assert!(
        warnings[0]
            .message
            .starts_with("Warning: autovacuum is disabled, so nothing is reclaiming completed jobs: job_common has autovacuum_enabled = false")
    );
    assert_eq!(
        warnings[0].data.as_ref().unwrap()["table"],
        "job_common"
    );

    make_garbage(&boss, schema, 5).await;
    stats_settle().await;
    boss.supervise().await.unwrap();
    assert_eq!(
        warnings_of(&boss, WarningType::AutovacuumDisabled)
            .await
            .len(),
        1
    );
}

#[tokio::test]
async fn vacuum_monitoring_can_be_turned_off() {
    let schema = "vac_off";
    let boss = unvacuumed(schema, false).await;
    for _ in 0..2 {
        make_garbage(&boss, schema, 5).await;
        stats_settle().await;
        boss.supervise().await.unwrap();
    }
    assert!(
        warnings_of(&boss, WarningType::AutovacuumDisabled)
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn a_vacuum_held_back_by_an_open_transaction_names_the_holder() {
    let schema = "vac_xmin";
    let boss = common::fresh_boss_with(schema, |builder| {
        builder.persist_warnings(true)
    })
    .await;
    common::execute(
        boss.pool(),
        format!(
            "ALTER TABLE {schema}.job_common SET (autovacuum_vacuum_threshold = 0, autovacuum_vacuum_scale_factor = 0)"
        ),
    )
    .await;
    boss.create_queue(
        "q",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();

    let mut holder = common::pool().await.acquire().await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(
        "SET application_name = 'vac_report'; BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1;"
            .to_string(),
    ))
    .execute(&mut *holder)
    .await
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    for _ in 0..2 {
        make_garbage(&boss, schema, 5).await;
        common::execute(
            boss.pool(),
            format!("VACUUM {schema}.job_common"),
        )
        .await;
        stats_settle().await;
        boss.supervise().await.unwrap();
    }
    let warnings = warnings_of(&boss, WarningType::XminHorizon).await;
    sqlx::raw_sql(sqlx::AssertSqlSafe(
        "ROLLBACK".to_string(),
    ))
    .execute(&mut *holder)
    .await
    .unwrap();

    assert_eq!(warnings.len(), 1);
    let data = warnings[0].data.as_ref().unwrap();
    assert_eq!(data["source"], "backends");
    assert_eq!(
        data["holderApplicationName"],
        "vac_report"
    );
    assert!(
        warnings[0]
            .message
            .contains("another application (application_name 'vac_report'")
    );
}

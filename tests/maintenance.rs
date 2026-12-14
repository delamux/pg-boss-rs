mod common;

use std::time::Duration;

use pg_boss::{
    FetchOptions, FlowJob, HandlerError, InstancesQuery, JobId, PgBoss, PgBossBuilder,
    QueueOptions, QueuePolicy, ReindexOptions, SendOptions, SuperviseOptions, WarningType,
    WarningsQuery, WorkOptions,
};
use serde_json::Value;

fn quick_monitor(builder: PgBossBuilder) -> PgBossBuilder {
    builder
        .monitor_interval(Duration::from_secs(1))
        .maintenance_interval(Duration::from_secs(1))
}

async fn queue(boss: &PgBoss, name: &str, options: QueueOptions) {
    boss.create_queue(name, options).await.unwrap();
}

async fn send(boss: &PgBoss, name: &str) -> JobId {
    boss.send(name, None, SendOptions::default())
        .await
        .unwrap()
        .unwrap()
}

async fn scalar(boss: &PgBoss, sql: String) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .fetch_one(boss.pool())
        .await
        .unwrap()
}

async fn expire_retention(boss: &PgBoss, schema: &str, id: JobId) {
    common::execute(
        boss.pool(),
        format!(
            "UPDATE {schema}.job SET keep_until = now() - interval '1 second' WHERE id = '{id}'"
        ),
    )
    .await;
}

#[tokio::test]
async fn dependency_rows_of_deleted_jobs_are_cleaned_up() {
    let schema = "mt_dependency_cleanup";
    let boss = common::fresh_boss_with(schema, quick_monitor).await;
    let deletes = QueueOptions::builder()
        .delete_after(Duration::from_secs(60))
        .retry_limit(0)
        .build()
        .unwrap();
    queue(&boss, "extract", deletes).await;
    queue(&boss, "render", QueueOptions::default()).await;
    let ids = boss
        .flow(vec![
            FlowJob::new("a", "extract"),
            FlowJob::new("b", "extract"),
            FlowJob::new("out", "render").depends_on(["a", "b"]),
        ])
        .await
        .unwrap();
    let (parent, child) = (ids["a"], ids["out"]);

    let details = boss.get_job_by_id("render", child).await.unwrap().unwrap();
    assert!(details.blocked());
    assert!(!details.blocking());
    assert_eq!(details.pending_dependencies(), 2);
    let source = boss
        .get_job_by_id("extract", parent)
        .await
        .unwrap()
        .unwrap();
    assert!(source.blocking());
    assert!(!source.blocked());

    boss.fetch("extract", FetchOptions::default())
        .await
        .unwrap();
    // A completed parent is kept until the flow resolves; a failed one can be deleted at once.
    boss.fail("extract", &[parent], None).await.unwrap();
    common::execute(
        boss.pool(),
        format!(
            "UPDATE {schema}.job SET completed_on = now() - interval '1 hour' WHERE id = '{parent}'"
        ),
    )
    .await;
    let rows_of = |id: JobId| {
        format!("SELECT count(*) FROM {schema}.job_dependency WHERE parent_id = '{id}'")
    };
    assert_eq!(scalar(&boss, rows_of(parent)).await, 1);

    boss.supervise().await.unwrap();
    assert!(
        boss.get_job_by_id("extract", parent)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(scalar(&boss, rows_of(parent)).await, 0);
    assert_eq!(
        scalar(&boss, rows_of(ids["b"])).await,
        1
    );
}

#[tokio::test]
async fn every_maintenance_statement_is_timed() {
    let schema = "mt_slow_query";
    let boss = common::fresh_boss_with(schema, |builder| {
        quick_monitor(builder)
            .persist_warnings(true)
            .warning_slow_query(Duration::ZERO)
    })
    .await;
    queue(&boss, "q", QueueOptions::default()).await;
    boss.supervise().await.unwrap();

    let slow = WarningsQuery::builder()
        .kind(WarningType::SlowQuery)
        .build()
        .unwrap();
    let warnings = boss.get_warnings(slow).await.unwrap();
    assert!(!warnings.is_empty());
    let data = warnings[0].data.as_ref().unwrap();
    assert!(data["elapsed"].is_number());
    assert!(data["sql"].as_str().is_some_and(|sql| !sql.is_empty()));
}

#[tokio::test]
async fn a_pass_can_cover_one_queue() {
    let schema = "mt_supervise_one";
    let boss = common::fresh_boss_with(schema, quick_monitor).await;
    queue(&boss, "kept", QueueOptions::default()).await;
    queue(&boss, "swept", QueueOptions::default()).await;
    let kept = send(&boss, "kept").await;
    let swept = send(&boss, "swept").await;
    expire_retention(&boss, schema, kept).await;
    expire_retention(&boss, schema, swept).await;

    let one = SuperviseOptions::builder()
        .queue("swept")
        .no_reindex()
        .build()
        .unwrap();
    boss.supervise_with(one).await.unwrap();
    assert!(boss.get_job_by_id("swept", swept).await.unwrap().is_none());
    assert!(boss.get_job_by_id("kept", kept).await.unwrap().is_some());

    let missing = SuperviseOptions::builder()
        .queue("nowhere")
        .build()
        .unwrap();
    boss.supervise_with(missing).await.unwrap();
}

#[tokio::test]
async fn concurrent_passes_run_one_after_the_other() {
    let boss = common::fresh_boss_with("mt_supervise_serial", quick_monitor).await;
    queue(&boss, "q", QueueOptions::default()).await;
    let (first, second) = tokio::join!(boss.supervise(), boss.supervise());
    first.unwrap();
    second.unwrap();
    assert!(!boss.is_maintaining());
}

#[tokio::test]
async fn an_index_too_large_to_rebuild_is_reported_as_bloated() {
    let schema = "mt_index_bloat";
    let boss = common::fresh_boss_with(schema, |builder| {
        quick_monitor(builder).persist_warnings(true)
    })
    .await;
    queue(&boss, "q", QueueOptions::default()).await;
    common::execute(
        boss.pool(),
        format!("VACUUM ANALYZE {schema}.job_common"),
    )
    .await;
    let capped = ReindexOptions::builder()
        .min_pages(0)
        .max_entries_per_page(1e9)
        .min_size_ratio(0.0)
        .max_index_bytes(1)
        .build()
        .unwrap();
    let pass = SuperviseOptions::builder()
        .queue("q")
        .reindex(capped)
        .build()
        .unwrap();
    boss.supervise_with(pass).await.unwrap();

    let bloat = WarningsQuery::builder()
        .kind(WarningType::IndexBloat)
        .build()
        .unwrap();
    let warnings = boss.get_warnings(bloat).await.unwrap();
    let common_i1 = warnings
        .iter()
        .find(|warning| warning.data.as_ref().unwrap()["name"] == "job_common_i1")
        .expect("job_common_i1 is reported");
    assert!(common_i1.message.contains("larger than max_index_bytes"));
    assert_eq!(
        common_i1.data.as_ref().unwrap()["table"],
        "job_common"
    );
}

#[tokio::test]
async fn deleting_all_jobs_of_a_partitioned_queue_truncates_its_table() {
    let schema = "mt_delete_partitioned";
    let boss = common::fresh_boss_with(schema, quick_monitor).await;
    queue(
        &boss,
        "own",
        QueueOptions::builder().partition(true).build().unwrap(),
    )
    .await;
    queue(&boss, "shared", QueueOptions::default()).await;
    let own = send(&boss, "own").await;
    send(&boss, "shared").await;
    send(&boss, "shared").await;
    boss.supervise().await.unwrap();
    let before = boss.get_queue("own").await.unwrap().unwrap();
    assert_eq!(before.counts().queued, 1);
    assert_ne!(before.table(), "job_common");

    assert_eq!(
        boss.delete_all_jobs("own").await.unwrap(),
        None
    );
    assert!(boss.get_job_by_id("own", own).await.unwrap().is_none());
    let after = boss.get_queue("own").await.unwrap().unwrap();
    assert_eq!(after.counts().queued, 0);
    assert_eq!(after.counts().total, 0);

    assert_eq!(
        boss.delete_all_jobs("shared").await.unwrap(),
        Some(2)
    );
}

#[tokio::test]
async fn deleting_every_job_zeroes_every_queue() {
    let schema = "mt_delete_every";
    let boss = common::fresh_boss_with(schema, quick_monitor).await;
    queue(&boss, "a", QueueOptions::default()).await;
    queue(
        &boss,
        "b",
        QueueOptions::builder().partition(true).build().unwrap(),
    )
    .await;
    let a = send(&boss, "a").await;
    let b = send(&boss, "b").await;
    boss.supervise().await.unwrap();

    boss.delete_every_job().await.unwrap();
    assert!(boss.get_job_by_id("a", a).await.unwrap().is_none());
    assert!(boss.get_job_by_id("b", b).await.unwrap().is_none());
    for name in ["a", "b"] {
        let counts = boss.get_queue(name).await.unwrap().unwrap().counts();
        assert_eq!(
            (counts.queued, counts.total),
            (0, 0),
            "{name}"
        );
    }
}

#[tokio::test]
async fn queues_report_their_singletons_and_throughput() {
    let schema = "mt_queue_fields";
    let boss = common::fresh_boss_with(schema, |builder| {
        quick_monitor(builder).persist_queue_stats(true)
    })
    .await;
    queue(
        &boss,
        "q",
        QueueOptions::builder()
            .policy(QueuePolicy::Singleton)
            .build()
            .unwrap(),
    )
    .await;
    let fresh = boss.get_queue("q").await.unwrap().unwrap();
    assert_eq!(fresh.singletons_active(), None);
    assert_eq!(fresh.deltas().seconds, None);
    assert_eq!(fresh.table(), "job_common");

    boss.send(
        "q",
        None,
        SendOptions::builder().singleton_key("k").build().unwrap(),
    )
    .await
    .unwrap();
    boss.fetch("q", FetchOptions::default()).await.unwrap();
    boss.supervise().await.unwrap();
    let counted = boss.get_queue("q").await.unwrap().unwrap();
    assert_eq!(
        counted.singletons_active(),
        Some(&["k".to_string()][..])
    );
}

#[tokio::test]
async fn the_registry_records_workers_metrics_and_config() {
    let schema = "mt_registry";
    let boss = common::fresh_boss_with(schema, |builder| {
        builder.instance_heartbeat(Duration::from_secs(1))
    })
    .await;
    queue(&boss, "q", QueueOptions::default()).await;
    let options = WorkOptions::builder()
        .batch_size(3)
        .local_concurrency(2)
        .build()
        .unwrap();
    let work = boss
        .work("q", options, |_| async {
            Ok::<Value, HandlerError>(Value::Null)
        })
        .await
        .unwrap();

    let me = |boss: &PgBoss| {
        let boss = boss.clone();
        async move {
            boss.get_instances(InstancesQuery::default())
                .await
                .unwrap()
                .into_iter()
                .find(|instance| instance.id == boss.instance_id())
                .unwrap()
        }
    };
    let recorded = common::eventually(Duration::from_secs(20), || async {
        me(&boss).await.workers[0]["localConcurrency"] == 2
    })
    .await;
    assert!(
        recorded,
        "a beat records the folded worker"
    );

    let instance = me(&boss).await;
    let worker = &instance.workers[0];
    assert_eq!(worker["id"], serde_json::json!(work));
    assert_eq!(worker["queue"], "q");
    assert_eq!(worker["batchSize"], 3);
    assert!(worker["options"].is_object());
    let metrics = instance.metrics.unwrap();
    assert!(
        metrics["cpuLimit"]
            .as_f64()
            .is_some_and(|cores| cores > 0.0)
    );
    assert_eq!(metrics["heapUsed"], Value::Null);
    assert!(instance.config["cronMonitorIntervalSeconds"].is_number());
    assert!(instance.config.get("cronWorkerIntervalSeconds").is_none());
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn a_predecessor_still_live_is_counted_once_it_goes_quiet() {
    let schema = "mt_crash_recount";
    let first = common::fresh_boss_with(schema, |builder| {
        builder.instance_name("worker")
    })
    .await;
    common::execute(
        first.pool(),
        format!(
            "UPDATE {schema}.instance SET id = gen_random_uuid(),
               started_on = now() - interval '20 minutes', heartbeat_on = now(),
               heartbeat_seconds = 1"
        ),
    )
    .await;
    let second = common::another_boss(schema, |builder| {
        builder.instance_name("worker")
    })
    .await;
    let restarts = |boss: PgBoss| async move {
        boss.get_instances(InstancesQuery::default())
            .await
            .unwrap()
            .into_iter()
            .find(|instance| instance.id == boss.instance_id())
            .map(|instance| instance.crash_restarts)
    };
    assert_eq!(restarts(second.clone()).await, Some(0));
    let counted = common::eventually(Duration::from_secs(30), || {
        let second = second.clone();
        async move { restarts(second).await == Some(1) }
    })
    .await;
    assert!(
        counted,
        "the recount finds the predecessor quiet"
    );
    drop(first);
}

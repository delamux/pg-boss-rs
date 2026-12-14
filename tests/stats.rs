mod common;

use pg_boss::{
    FetchOptions, PgBoss, QueueOptions, QueueStatsOptions, SendOptions, StatsBucket, Timestamp,
};

async fn send(boss: &PgBoss, count: usize) {
    for _ in 0..count {
        boss.send("q", None, SendOptions::default())
            .await
            .unwrap()
            .unwrap();
    }
}

async fn sql(boss: &PgBoss, statement: String) {
    common::execute(boss.pool(), statement).await;
}

#[tokio::test]
async fn the_live_cache_is_recounted_only_when_stale() {
    let boss = common::fresh_boss("obs_cache").await;
    boss.create_queue(
        "q",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    send(&boss, 3).await;

    let first = boss
        .get_queue_stats("q", QueueStatsOptions::default())
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].queued_count, 3);
    assert_eq!(first[0].created_delta, None);
    assert_eq!(first[0].wait_bins, None);

    send(&boss, 2).await;
    let cached = boss
        .get_queue_stats("q", QueueStatsOptions::default())
        .await
        .unwrap();
    assert_eq!(
        cached[0].queued_count, 3,
        "a fresh cache is served as it is"
    );
    let forced = QueueStatsOptions::builder().force(true).build().unwrap();
    assert_eq!(
        boss.get_queue_stats("q", forced.clone()).await.unwrap()[0].queued_count,
        3
    );

    sql(
        &boss,
        "UPDATE obs_cache.queue SET monitor_on = now() - interval '2 minutes'".into(),
    )
    .await;
    assert_eq!(
        boss.get_queue_stats("q", forced).await.unwrap()[0].queued_count,
        5
    );
    assert!(matches!(
        boss.get_queue_stats("missing", QueueStatsOptions::default())
            .await,
        Err(pg_boss::Error::QueueNotFound(_))
    ));
}

#[tokio::test]
async fn recorded_history_carries_throughput_and_latency() {
    let boss = common::fresh_boss_with("obs_history", |builder| {
        builder.persist_queue_stats(true)
    })
    .await;
    boss.create_queue(
        "q",
        QueueOptions::builder().retry_limit(0).build().unwrap(),
    )
    .await
    .unwrap();
    boss.supervise().await.unwrap();

    send(&boss, 3).await;
    let jobs = boss
        .fetch(
            "q",
            FetchOptions::builder().batch_size(3).build().unwrap(),
        )
        .await
        .unwrap();
    let ids: Vec<_> = jobs.iter().map(|job| job.id()).collect();
    boss.complete("q", &ids[..2], None).await.unwrap();
    boss.fail("q", &ids[2..], None).await.unwrap();
    sql(
        &boss,
        "UPDATE obs_history.job SET created_on = now() - interval '30 minutes',
           start_after = now() - interval '30 minutes',
           started_on = now() - interval '30 minutes' + interval '2 seconds',
           completed_on = now() - interval '30 minutes' + interval '7 seconds';
         UPDATE obs_history.queue SET monitor_on = NULL, monitor_claim_on = NULL,
           delta_on = now() - interval '1 hour'"
            .into(),
    )
    .await;
    boss.supervise().await.unwrap();

    let options = QueueStatsOptions::builder()
        .percentiles([50, 50, 99])
        .build()
        .unwrap();
    let history = boss.get_queue_stats("q", options).await.unwrap();
    assert_eq!(history.len(), 2);
    let newest = &history[0];
    assert_eq!(newest.created_delta, Some(3));
    assert_eq!(newest.completed_delta, Some(2));
    assert_eq!(newest.failed_delta, Some(1));
    assert!(
        newest
            .delta_seconds
            .is_some_and(|seconds| (3580..=3600).contains(&seconds))
    );
    assert_eq!(
        newest
            .wait_bins
            .as_ref()
            .map(|bins| bins.iter().sum::<i64>()),
        Some(3)
    );
    let percentiles = newest.percentiles.as_ref().unwrap();
    assert_eq!(
        percentiles.iter().map(|p| p.p).collect::<Vec<_>>(),
        vec![50.0, 99.0]
    );
    let wait = percentiles[0].wait_seconds.unwrap();
    let run = percentiles[0].run_seconds.unwrap();
    assert!(
        (1.8..=2.6).contains(&wait),
        "wait p50 {wait}"
    );
    assert!(
        (3.6..=5.2).contains(&run),
        "run p50 {run}"
    );
    assert_eq!(
        history[1].created_delta,
        Some(0),
        "the first pass has no window yet"
    );
    assert_eq!(history[1].delta_seconds, None);

    let bucketed = QueueStatsOptions::builder()
        .bucket(StatsBucket::Seconds(86_400))
        .build()
        .unwrap();
    let buckets = boss.get_queue_stats("q", bucketed).await.unwrap();
    assert_eq!(buckets.len(), 1);
    assert_eq!(buckets[0].completed_delta, Some(2));
    assert_eq!(
        buckets[0]
            .wait_bins
            .as_ref()
            .map(|bins| bins.iter().sum::<i64>()),
        Some(3)
    );
    let points = QueueStatsOptions::builder()
        .bucket(StatsBucket::MaxDataPoints(1))
        .build()
        .unwrap();
    assert_eq!(
        boss.get_queue_stats("q", points).await.unwrap().len(),
        1
    );
}

#[tokio::test]
async fn old_stats_partitions_are_dropped() {
    let boss = common::fresh_boss_with("obs_partitions", |builder| {
        builder.persist_queue_stats(true)
    })
    .await;
    sql(
        &boss,
        "CREATE TABLE obs_partitions.queue_stats_20200101 PARTITION OF obs_partitions.queue_stats
           FOR VALUES FROM ('2020-01-01 00:00:00+00') TO ('2020-01-02 00:00:00+00')"
            .into(),
    )
    .await;
    boss.supervise().await.unwrap();
    let partitions: Vec<String> = sqlx::query_scalar(
        "SELECT c.relname::text FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
         JOIN pg_class p ON p.oid = i.inhparent JOIN pg_namespace n ON n.oid = p.relnamespace
         WHERE n.nspname = 'obs_partitions' AND p.relname = 'queue_stats'",
    )
    .fetch_all(boss.pool())
    .await
    .unwrap();
    assert!(!partitions.contains(&"queue_stats_20200101".to_string()));
    let today = format!(
        "queue_stats_{}",
        Timestamp::now().to_rfc3339()[..10].replace('-', "")
    );
    assert!(partitions.contains(&today));
}

#[tokio::test]
async fn a_late_commit_is_trued_up_onto_the_window_that_missed_it() {
    let schema = "cn_true_up";
    let boss = common::fresh_boss_with(schema, |builder| {
        builder.persist_queue_stats(true)
    })
    .await;
    boss.create_queue("q", QueueOptions::default())
        .await
        .unwrap();
    let rearm = format!("UPDATE {schema}.queue SET monitor_on = NULL, monitor_claim_on = NULL");
    boss.supervise().await.unwrap();
    sql(
        &boss,
        format!(
            "UPDATE {schema}.queue SET delta_on = now() - interval '20 minutes';
             UPDATE {schema}.queue_stats SET delta_on = now() - interval '20 minutes';
             {rearm}"
        ),
    )
    .await;
    boss.supervise().await.unwrap();

    // Committed after the pass that counted its window, as a long transaction would.
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    sql(
        &boss,
        format!(
            "UPDATE {schema}.job SET created_on = now() - interval '5 minutes' WHERE id = '{id}';
             {rearm}"
        ),
    )
    .await;
    boss.supervise().await.unwrap();

    let history = boss
        .get_queue_stats("q", QueueStatsOptions::default())
        .await
        .unwrap();
    assert_eq!(history.len(), 3);
    assert_eq!(
        history[1].created_delta,
        Some(1),
        "the window the job was created in"
    );
    assert_eq!(history[0].created_delta, Some(0));
}

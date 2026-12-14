mod common;

use pg_boss::{QueueOptions, SendOptions, WarningType, WarningsQuery};

async fn backlog(schema: &str, persist: bool) -> pg_boss::PgBoss {
    let boss = common::fresh_boss_with(schema, |builder| {
        builder.persist_warnings(persist).warning_queue_size(2)
    })
    .await;
    boss.create_queue(
        "q",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    for _ in 0..3 {
        boss.send("q", None, SendOptions::default()).await.unwrap();
    }
    boss.supervise().await.unwrap();
    boss
}

#[tokio::test]
async fn a_backlog_warning_is_persisted() {
    let boss = backlog("obs_warn_backlog", true).await;
    let warnings = boss.get_warnings(WarningsQuery::default()).await.unwrap();
    assert_eq!(warnings.len(), 1);
    assert_eq!(
        warnings[0].kind,
        WarningType::QueueBacklog
    );
    assert!(
        warnings[0]
            .message
            .starts_with("Warning: large queue backlog: queue \"q\" has 3 jobs")
    );
    assert_eq!(
        warnings[0].data.as_ref().unwrap()["queuedCount"],
        3
    );

    let other = WarningsQuery::builder()
        .kind(WarningType::ClockSkew)
        .build()
        .unwrap();
    assert!(boss.get_warnings(other).await.unwrap().is_empty());
    let page = WarningsQuery::builder()
        .after(warnings[0].id)
        .build()
        .unwrap();
    assert!(boss.get_warnings(page).await.unwrap().is_empty());
    let gone = WarningsQuery::builder()
        .after(pg_boss::WarningId::random())
        .build()
        .unwrap();
    assert!(boss.get_warnings(gone).await.is_err());
}

#[tokio::test]
async fn warnings_are_only_logged_unless_persisted() {
    let boss = backlog("obs_warn_off", false).await;
    assert!(
        boss.get_warnings(WarningsQuery::default())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn old_warnings_are_deleted() {
    let boss = common::fresh_boss_with("obs_warn_retention", |builder| {
        builder.persist_warnings(true)
    })
    .await;
    common::execute(
        boss.pool(),
        "INSERT INTO obs_warn_retention.warning (type, message, created_on)
         VALUES ('slow_query', 'old', now() - interval '400 days'), ('future_kind', 'new', now())"
            .into(),
    )
    .await;
    boss.supervise().await.unwrap();
    let left = boss.get_warnings(WarningsQuery::default()).await.unwrap();
    assert_eq!(left.len(), 1);
    assert_eq!(
        left[0].kind,
        WarningType::Other("future_kind".into())
    );
}

#[tokio::test]
async fn a_backlog_at_its_threshold_is_not_a_warning() {
    let boss = common::fresh_boss_with("obs_warn_edge", |builder| {
        builder.persist_warnings(true).warning_queue_size(3)
    })
    .await;
    boss.create_queue(
        "q",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    for _ in 0..3 {
        boss.send("q", None, SendOptions::default()).await.unwrap();
    }
    boss.supervise().await.unwrap();
    assert!(
        boss.get_warnings(WarningsQuery::default())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn a_paused_queue_with_jobs_is_a_warning_once_per_pause() {
    let boss = common::fresh_boss_with("obs_warn_paused", |builder| {
        builder.persist_warnings(true)
    })
    .await;
    boss.create_queue(
        "q",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    boss.send("q", None, SendOptions::default()).await.unwrap();
    boss.pause_queue("q").await.unwrap();
    boss.supervise().await.unwrap();
    common::execute(
        boss.pool(),
        "UPDATE obs_warn_paused.queue SET monitor_on = NULL".into(),
    )
    .await;
    boss.supervise().await.unwrap();

    let paused = WarningsQuery::builder()
        .kind(WarningType::QueuePaused)
        .build()
        .unwrap();
    let warnings = boss.get_warnings(paused).await.unwrap();
    assert_eq!(warnings.len(), 1);
    assert!(
        warnings[0]
            .message
            .starts_with("Warning: paused queue holds jobs: queue \"q\" has been paused since")
    );
    assert_eq!(
        warnings[0].data.as_ref().unwrap()["queuedCount"],
        1
    );
}

#[tokio::test]
async fn an_unsendable_schedule_is_a_warning() {
    let boss = common::fresh_boss_with("obs_warn_schedule", |builder| {
        builder.persist_warnings(true)
    })
    .await;
    boss.create_queue(
        "q",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    boss.schedule(
        "q",
        "* * * * *",
        None,
        Default::default(),
    )
    .await
    .unwrap();
    common::execute(
        boss.pool(),
        "UPDATE obs_warn_schedule.schedule SET cron = 'not a cron'".into(),
    )
    .await;
    boss.run_cron().await.unwrap();

    let invalid = WarningsQuery::builder()
        .kind(WarningType::InvalidSchedule)
        .build()
        .unwrap();
    let warnings = boss.get_warnings(invalid).await.unwrap();
    assert_eq!(warnings.len(), 1);
    assert_eq!(
        warnings[0].data.as_ref().unwrap()["cron"],
        "not a cron"
    );
}

#[tokio::test]
async fn a_handler_past_its_expiry_is_a_warning() {
    let boss = common::fresh_boss_with("obs_warn_overrun", |builder| {
        builder.persist_warnings(true)
    })
    .await;
    boss.create_queue(
        "q",
        QueueOptions::builder()
            .expire_in(std::time::Duration::from_secs(1))
            .build()
            .unwrap(),
    )
    .await
    .unwrap();
    boss.work(
        "q",
        pg_boss::WorkOptions::default(),
        |_| async {
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            Ok(serde_json::Value::Null)
        },
    )
    .await
    .unwrap();
    boss.send("q", None, SendOptions::default()).await.unwrap();

    let overrun = WarningsQuery::builder()
        .kind(WarningType::HandlerOverrun)
        .build()
        .unwrap();
    common::eventually(
        std::time::Duration::from_secs(5),
        || async { boss.get_warnings(overrun.clone()).await.unwrap().len() == 1 },
    )
    .await;
    boss.stop().await.unwrap();
}

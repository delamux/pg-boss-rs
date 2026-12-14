mod common;

use std::time::Duration;

use pg_boss::InstancesQuery;

#[tokio::test]
async fn a_started_client_is_registered_until_it_stops() {
    let boss = common::fresh_boss_with("obs_inst_live", |builder| {
        builder.instance_name("api")
    })
    .await;
    let instances = boss.get_instances(InstancesQuery::default()).await.unwrap();
    assert_eq!(instances.len(), 1);
    let me = &instances[0];
    assert_eq!(me.id, boss.instance_id());
    assert_eq!(me.name.as_deref(), Some("api"));
    assert!(me.live);
    assert!(!me.host.is_empty());
    assert_eq!(me.config["persistWarnings"], false);
    assert_eq!(me.crash_restarts, 0);

    boss.stop().await.unwrap();
    let stopped = boss.get_instances(InstancesQuery::default()).await.unwrap();
    assert!(stopped[0].stopped_on.is_some());
    assert!(!stopped[0].live);
}

#[tokio::test]
async fn a_client_can_stay_unregistered() {
    let boss = common::fresh_boss_with("obs_inst_off", |builder| {
        builder.register_instance(false)
    })
    .await;
    assert!(
        boss.get_instances(InstancesQuery::default())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn the_heartbeat_moves_and_restores_a_pruned_row() {
    let boss = common::fresh_boss_with("obs_inst_beat", |builder| {
        builder.instance_heartbeat(Duration::from_secs(1))
    })
    .await;
    common::execute(
        boss.pool(),
        "DELETE FROM obs_inst_beat.instance".into(),
    )
    .await;
    let back = common::eventually(Duration::from_secs(5), || async {
        boss.get_instances(InstancesQuery::default())
            .await
            .unwrap()
            .len()
            == 1
    })
    .await;
    assert!(back, "the next beat restores the row");
}

#[tokio::test]
async fn a_crashed_predecessor_counts_as_a_restart() {
    let first = common::fresh_boss_with("obs_inst_crash", |builder| {
        builder.instance_name("worker")
    })
    .await;
    common::execute(
        first.pool(),
        "UPDATE obs_inst_crash.instance SET started_on = now() - interval '20 minutes',
           heartbeat_on = now() - interval '10 minutes'"
            .into(),
    )
    .await;
    let second = common::another_boss("obs_inst_crash", |builder| {
        builder.instance_name("worker")
    })
    .await;
    let instances = second
        .get_instances(InstancesQuery::default())
        .await
        .unwrap();
    let me = instances
        .iter()
        .find(|instance| instance.id == second.instance_id())
        .unwrap();
    assert_eq!(me.crash_restarts, 1);
    assert!(me.crash_restarts_since.is_some());
}

#[tokio::test]
async fn long_quiet_rows_are_deleted_and_paging_follows_start_order() {
    let boss = common::fresh_boss("obs_inst_retention").await;
    let other = common::another_boss("obs_inst_retention", |builder| builder).await;
    let page = boss
        .get_instances(InstancesQuery::new(None, Some(1)).unwrap())
        .await
        .unwrap();
    let rest = boss
        .get_instances(InstancesQuery::new(Some(page[0].id), None).unwrap())
        .await
        .unwrap();
    assert_eq!(rest.len(), 1);
    assert_ne!(rest[0].id, page[0].id);

    common::execute(
        boss.pool(),
        format!(
            "UPDATE obs_inst_retention.instance SET heartbeat_on = now() - interval '8 days' WHERE id = '{}'",
            other.instance_id()
        ),
    )
    .await;
    boss.supervise().await.unwrap();
    let left = boss.get_instances(InstancesQuery::default()).await.unwrap();
    assert_eq!(
        left.iter().map(|instance| instance.id).collect::<Vec<_>>(),
        vec![boss.instance_id()]
    );
    assert!(InstancesQuery::new(None, Some(0)).is_err());
}

#[tokio::test]
async fn a_start_that_took_retries_records_its_attempt() {
    let schema = "cn_start_attempt";
    let pool = common::pool().await;
    common::drop_schema(&pool, schema).await;
    let late = pg_boss::PgBoss::builder()
        .pool(pool)
        .schema(schema)
        .migrate(false)
        .supervise(false)
        .schedule(false)
        .listen_notify(false)
        .build()
        .unwrap();
    let mut events = late.events();
    let starting = tokio::spawn({
        let late = late.clone();
        async move {
            late.start_with(
                pg_boss::StartOptions::default().attempts(std::num::NonZeroU32::new(3).unwrap()),
            )
            .await
        }
    });
    loop {
        match events.recv().await.unwrap() {
            pg_boss::Event::Warning { kind, .. } if kind == "start_retry" => break,
            _ => {}
        }
    }
    let installer = common::another_boss(schema, |builder| builder).await;
    starting.await.unwrap().unwrap();

    let instances = late.get_instances(InstancesQuery::default()).await.unwrap();
    let mine = instances
        .iter()
        .find(|instance| instance.id == late.instance_id())
        .unwrap();
    // The second attempt, unless the install outlasted the first wait.
    let attempt = mine.config["startAttempt"].as_u64();
    assert!(
        attempt.is_some_and(|attempt| attempt >= 2),
        "{attempt:?}"
    );
    let theirs = instances
        .iter()
        .find(|instance| instance.id == installer.instance_id())
        .unwrap();
    assert!(theirs.config.get("startAttempt").is_none());
    late.stop().await.unwrap();
    installer.stop().await.unwrap();
}

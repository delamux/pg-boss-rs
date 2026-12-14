mod common;

use pg_boss::{
    Error, FetchOptions, MissedPolicy, PgBoss, QueueOptions, ScheduleOptions, SendOptions,
    Timestamp,
};
use serde_json::json;

async fn boss_with_queue(schema: &str) -> PgBoss {
    let boss = common::fresh_boss(schema).await;
    boss.create_queue(
        "q",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    boss
}

async fn rewind(boss: &PgBoss, sent_on: &str) {
    let schema = boss.schema();
    common::execute(
        boss.pool(),
        format!("UPDATE {schema}.schedule SET sent_on = now() - interval '{sent_on}'; UPDATE {schema}.version SET cron_on = NULL"),
    )
    .await;
}

async fn queued(boss: &PgBoss) -> usize {
    let batch = FetchOptions::builder()
        .batch_size(100)
        .ignore_start_after(true)
        .build()
        .unwrap();
    boss.fetch("q", batch).await.unwrap().len()
}

#[tokio::test]
async fn stores_and_replaces_a_schedule() {
    let boss = boss_with_queue("schedule_store").await;
    let options = ScheduleOptions::builder()
        .timezone("Europe/Madrid".parse().unwrap())
        .build()
        .unwrap();
    boss.schedule(
        "q",
        "0 9 * * *",
        json!({"report": "daily"}),
        options,
    )
    .await
    .unwrap();
    let stored = boss.get_schedule("q", "").await.unwrap().unwrap();
    assert_eq!(stored.cron(), "0 9 * * *");
    assert_eq!(stored.timezone(), "Europe/Madrid");
    assert_eq!(
        stored.data(),
        Some(&json!({"report": "daily"}))
    );
    assert_eq!(
        stored.options().unwrap()["tz"],
        json!("Europe/Madrid")
    );

    boss.schedule(
        "q",
        "*/5 * * * *",
        None,
        ScheduleOptions::default(),
    )
    .await
    .unwrap();
    let replaced = boss.get_schedules(Some("q"), None, None).await.unwrap();
    assert_eq!(replaced.len(), 1);
    assert_eq!(replaced[0].cron(), "*/5 * * * *");
    assert_eq!(replaced[0].timezone(), "UTC");
}

#[tokio::test]
async fn keys_tell_schedules_apart_and_unschedule_removes_one() {
    let boss = boss_with_queue("schedule_keys").await;
    for key in ["a", "b"] {
        let options = ScheduleOptions::builder().key(key).build().unwrap();
        boss.schedule("q", "* * * * *", None, options)
            .await
            .unwrap();
    }
    assert_eq!(
        boss.get_schedules(None, None, None).await.unwrap().len(),
        2
    );
    boss.unschedule("q", "a").await.unwrap();
    let left = boss.get_schedules(None, None, None).await.unwrap();
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].key(), "b");
}

#[tokio::test]
async fn refuses_bad_input() {
    let boss = boss_with_queue("schedule_bad").await;
    assert!(matches!(
        boss.schedule(
            "q",
            "every day",
            None,
            ScheduleOptions::default()
        )
        .await,
        Err(Error::InvalidCron(_))
    ));
    assert!(matches!(
        boss.schedule("ghost", "* * * * *", None, ScheduleOptions::default()).await,
        Err(Error::QueueNotFound(name)) if name == "ghost"
    ));
}

#[tokio::test]
async fn a_cron_pass_sends_the_due_occurrence_once() {
    let boss = boss_with_queue("schedule_send").await;
    let options = ScheduleOptions::builder()
        .send_options(SendOptions::builder().retry_limit(7).build().unwrap())
        .build()
        .unwrap();
    boss.schedule(
        "q",
        "* * * * *",
        json!({"tick": true}),
        options,
    )
    .await
    .unwrap();
    rewind(&boss, "90 seconds").await;
    boss.run_cron().await.unwrap();

    let batch = FetchOptions::builder().batch_size(10).build().unwrap();
    let jobs = boss.fetch_details("q", batch).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(
        jobs[0].job().data(),
        &json!({"tick": true})
    );
    assert_eq!(jobs[0].retry_limit(), 7);
    let schedule = boss.get_schedule("q", "").await.unwrap().unwrap();
    assert_eq!(
        schedule.last_job_id(),
        Some(jobs[0].job().id())
    );

    common::execute(
        boss.pool(),
        "UPDATE schedule_send.version SET cron_on = NULL".to_string(),
    )
    .await;
    boss.run_cron().await.unwrap();
    assert_eq!(queued(&boss).await, 0);
}

#[tokio::test]
async fn a_recent_pass_blocks_another_one() {
    let boss = boss_with_queue("schedule_claim").await;
    boss.schedule(
        "q",
        "* * * * *",
        None,
        ScheduleOptions::default(),
    )
    .await
    .unwrap();
    rewind(&boss, "90 seconds").await;
    common::execute(
        boss.pool(),
        "UPDATE schedule_claim.version SET cron_on = now()".to_string(),
    )
    .await;
    boss.run_cron().await.unwrap();
    assert_eq!(queued(&boss).await, 0);
}

#[tokio::test]
async fn missed_occurrences_follow_the_policy() {
    let boss = common::fresh_boss("schedule_missed").await;
    for name in ["skip", "once"] {
        boss.create_queue(
            name,
            QueueOptions::builder().build().unwrap(),
        )
        .await
        .unwrap();
    }
    let yearly = "0 0 1 1 *";
    boss.schedule(
        "skip",
        yearly,
        None,
        ScheduleOptions::default(),
    )
    .await
    .unwrap();
    let once = ScheduleOptions::builder()
        .missed(MissedPolicy::Once)
        .build()
        .unwrap();
    boss.schedule("once", yearly, None, once).await.unwrap();
    rewind(&boss, "2 years").await;
    boss.run_cron().await.unwrap();
    let all = FetchOptions::builder().batch_size(10).build().unwrap();
    assert_eq!(
        boss.fetch("skip", all.clone()).await.unwrap().len(),
        0
    );
    assert_eq!(
        boss.fetch("once", all).await.unwrap().len(),
        1
    );
}

#[tokio::test]
async fn deleting_the_queue_drops_its_schedules() {
    let boss = boss_with_queue("schedule_cascade").await;
    boss.schedule(
        "q",
        "* * * * *",
        None,
        ScheduleOptions::default(),
    )
    .await
    .unwrap();
    boss.delete_queue("q").await.unwrap();
    assert!(
        boss.get_schedules(None, None, None)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn second_precision_sends_every_occurrence_from_the_tick() {
    // The schedule must exist before a claim holder starts: it reads second-precision schedules
    // once per lease.
    let boss = common::fresh_boss_with("schedule_seconds", |builder| {
        builder.schedule(false)
    })
    .await;
    boss.create_queue(
        "q",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    let options = ScheduleOptions::builder()
        .precision(pg_boss::SchedulePrecision::Second)
        .build()
        .unwrap();
    boss.schedule("q", "* * * * * *", None, options)
        .await
        .unwrap();
    assert_eq!(
        boss.get_schedule("q", "")
            .await
            .unwrap()
            .unwrap()
            .options()
            .unwrap()["precision"],
        json!("second")
    );

    let ticker = common::another_boss("schedule_seconds", |builder| {
        builder.schedule(true)
    })
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(3500)).await;
    ticker.stop().await.unwrap();
    let sent = queued(&boss).await;
    boss.stop().await.unwrap();
    assert!(sent >= 2, "sent {sent}");
}

#[tokio::test]
async fn previews_upcoming_occurrences() {
    let boss = boss_with_queue("schedule_preview").await;
    let from: Timestamp = "2026-03-02T10:00:00Z".parse().unwrap();
    let next = boss
        .preview_schedule(
            "0 9 * * *",
            Some("Europe/Madrid".parse().unwrap()),
            Some(from),
            Some(2),
        )
        .unwrap();
    let expected: Vec<_> = ["2026-03-03T08:00:00Z", "2026-03-04T08:00:00Z"]
        .iter()
        .map(|text| text.parse::<Timestamp>().unwrap())
        .collect();
    assert_eq!(next, expected);
    assert!(
        boss.preview_schedule("0 9 * * *", None, None, Some(0))
            .is_err()
    );
    assert!(matches!(
        boss.preview_schedule("nope", None, None, None),
        Err(Error::InvalidCron(_))
    ));
}

#[tokio::test]
async fn sends_a_recurrence_rule() {
    let boss = boss_with_queue("schedule_rrule").await;
    boss.schedule(
        "q",
        "FREQ=MINUTELY",
        None,
        ScheduleOptions::default(),
    )
    .await
    .unwrap();
    let stored = boss.get_schedule("q", "").await.unwrap().unwrap();
    assert_eq!(
        stored.kind(),
        pg_boss::ScheduleKind::Rrule
    );

    rewind(&boss, "2 minutes").await;
    boss.run_cron().await.unwrap();
    assert_eq!(queued(&boss).await, 1);

    let past = "DTSTART:20200101T000000Z\nRRULE:FREQ=DAILY;COUNT=2";
    assert!(matches!(
        boss.schedule(
            "q",
            past,
            None,
            ScheduleOptions::default()
        )
        .await,
        Err(Error::InvalidCron(_))
    ));
    let preview = boss
        .preview_schedule(
            "FREQ=DAILY;BYHOUR=9;BYMINUTE=0;BYSECOND=0",
            Some("Europe/Madrid".parse().unwrap()),
            None,
            Some(3),
        )
        .unwrap();
    assert_eq!(preview.len(), 3);
}

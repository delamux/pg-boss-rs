mod common;

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use pg_boss::{
    Clock, Error, FetchOptions, PgBoss, PreviewOptions, QueueOptions, ScheduleOptions,
    SchedulePrecision, SendOptions, Timestamp,
};
use serde_json::{Value, json};
use sqlx::AssertSqlSafe;

const SEND_IT: &str = "__pgboss__send-it";

/// Moves every schedule's cursor back and frees the cron claim.
async fn rewind(boss: &PgBoss, by: &str) {
    let schema = boss.schema();
    common::execute(
        boss.pool(),
        format!("UPDATE {schema}.schedule SET sent_on = now() - interval '{by}'; UPDATE {schema}.version SET cron_on = NULL"),
    )
    .await;
}

async fn queued(boss: &PgBoss, name: &str) -> Vec<pg_boss::Job> {
    let batch = FetchOptions::builder()
        .batch_size(100)
        .ignore_start_after(true)
        .build()
        .unwrap();
    boss.fetch(name, batch).await.unwrap()
}

/// The send-it rows: singleton key, slot, state and data.
async fn bridges(
    boss: &PgBoss,
) -> Vec<(
    Option<String>,
    Option<String>,
    String,
    Option<Value>,
)> {
    sqlx::query_as(AssertSqlSafe(format!(
        "SELECT singleton_key, to_char(singleton_on, 'YYYY-MM-DD HH24:MI:SS'), state::text, data
        FROM {}.job WHERE name = '{SEND_IT}' ORDER BY singleton_on",
        boss.schema()
    )))
    .fetch_all(boss.pool())
    .await
    .unwrap()
}

#[tokio::test]
async fn a_minute_occurrence_files_a_completed_bridge_row() {
    let boss = common::boss_with_queue("sch_bridge").await;
    boss.schedule("q", "* * * * *", None).await.unwrap();
    rewind(&boss, "90 seconds").await;
    boss.run_cron().await.unwrap();

    assert_eq!(queued(&boss, "q").await.len(), 1);
    let rows = bridges(&boss).await;
    assert_eq!(rows.len(), 1);
    let (key, slot, state, data) = &rows[0];
    assert_eq!(key.as_deref(), Some("q__"));
    assert_eq!(state, "completed");
    let slot = slot.clone().unwrap();
    assert!(slot.ends_with(":00"), "slot {slot}");
    assert_eq!(
        data.clone().unwrap(),
        json!({"name": "q", "key": "", "slot": slot})
    );
}

#[tokio::test]
async fn an_occurrence_an_older_release_filed_is_not_sent_again() {
    let boss = common::boss_with_queue("sch_bridged").await;
    boss.create_queue(
        SEND_IT,
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    boss.schedule("q", "* * * * *", None).await.unwrap();
    let schema = boss.schema();
    common::execute(
        boss.pool(),
        format!(
            "INSERT INTO {schema}.job (name, state, completed_on, singleton_key, singleton_on)
            SELECT '{SEND_IT}', 'completed', now(), 'q__',
              date_trunc('minute', now() AT TIME ZONE 'UTC') - make_interval(mins => m)
            FROM generate_series(0, 3) AS m"
        ),
    )
    .await;
    rewind(&boss, "90 seconds").await;
    boss.run_cron().await.unwrap();

    assert!(queued(&boss, "q").await.is_empty());
    let schedule = boss.find_schedule("q", "").await.unwrap().unwrap();
    assert_eq!(schedule.last_job_id(), None);
}

#[tokio::test]
async fn the_pass_forwards_what_an_older_release_left_on_send_it() {
    let boss = common::boss_with_queue("sch_drain").await;
    boss.schedule_with(
        "q",
        "0 0 1 1 *",
        ScheduleOptions::builder().key("yearly").build().unwrap(),
    )
    .await
    .unwrap();
    boss.create_queue(
        SEND_IT,
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    let request = json!({
        "name": "q",
        "data": {"x": 1},
        "options": {"retryLimit": 5, "tz": "UTC", "db": {}, "missed": "skip"},
        "key": "yearly",
        "slot": "2026-01-01 00:00:00",
    });
    let filed = boss.send(SEND_IT, request).await.unwrap().unwrap();
    boss.run_cron().await.unwrap();

    let batch = FetchOptions::builder().batch_size(10).build().unwrap();
    let jobs = boss.fetch_details("q", batch).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].job().data(), &json!({"x": 1}));
    assert_eq!(jobs[0].retry_limit(), 5);
    let schedule = boss.find_schedule("q", "yearly").await.unwrap().unwrap();
    assert_eq!(
        schedule.last_job_id(),
        Some(jobs[0].job().id())
    );
    let left = boss.find_job(SEND_IT, filed).await.unwrap().unwrap();
    assert_eq!(
        left.state(),
        pg_boss::JobState::Completed
    );
}

#[tokio::test]
async fn a_throttled_occurrence_moves_to_the_next_slot() {
    let boss = common::boss_with_queue("sch_next_slot").await;
    let throttled = SendOptions::builder()
        .throttle(Duration::from_secs(60))
        .build()
        .unwrap();
    boss.send_with("q", None, throttled).await.unwrap().unwrap();
    let options = ScheduleOptions::builder()
        .send_options(
            SendOptions::builder()
                .debounce(Duration::from_secs(60))
                .build()
                .unwrap(),
        )
        .build()
        .unwrap();
    boss.schedule_with("q", "* * * * *", options).await.unwrap();
    rewind(&boss, "90 seconds").await;
    boss.run_cron().await.unwrap();

    assert_eq!(queued(&boss, "q").await.len(), 2);
    let schedule = boss.find_schedule("q", "").await.unwrap().unwrap();
    assert!(schedule.last_job_id().is_some());
}

#[tokio::test]
async fn a_debounce_is_refused_with_second_precision() {
    let boss = common::boss_with_queue("sch_refuse").await;
    let next_slot = SendOptions::builder()
        .debounce(Duration::from_secs(60))
        .build()
        .unwrap();
    let refused = ScheduleOptions::builder()
        .precision(SchedulePrecision::Second)
        .send_options(next_slot)
        .build();
    assert!(matches!(
        refused,
        Err(Error::InvalidOption {
            option: "debounce",
            ..
        })
    ));
    assert!(ScheduleOptions::builder().key("not valid").build().is_err());
    drop(boss);
}

#[tokio::test]
async fn only_the_claim_holder_sends_every_second() {
    let configure = |builder: pg_boss::PgBossBuilder| {
        builder
            .schedule(true)
            .cron_interval(Duration::from_secs(10))
    };
    // The claim holder reads the second-precision schedules once per lease, as pg-boss does, so
    // the schedule exists before either client can take the claim.
    let setup = common::fresh_boss_with("sch_lease", |builder| {
        builder.schedule(false)
    })
    .await;
    setup
        .create_queue(
            "q",
            QueueOptions::builder().build().unwrap(),
        )
        .await
        .unwrap();
    let options = ScheduleOptions::builder()
        .precision(SchedulePrecision::Second)
        .build()
        .unwrap();
    setup
        .schedule_with("q", "* * * * * *", options)
        .await
        .unwrap();
    let first = common::another_boss("sch_lease", configure).await;
    let second = common::another_boss("sch_lease", configure).await;
    // Waits for sends in five distinct seconds instead of a fixed window, so a slow start under
    // load delays the check rather than failing it.
    let reached = common::eventually(Duration::from_secs(30), || async {
        let (_, distinct, _) = lease_sends(&setup).await;
        distinct >= 5
    })
    .await;
    second.stop().await.unwrap();
    first.stop().await.unwrap();
    let (sent, distinct, span) = lease_sends(&setup).await;
    setup.stop().await.unwrap();
    assert!(
        reached,
        "sent {sent} in {distinct} distinct seconds"
    );
    // One sender sends once per second, plus one catch-up send; two senders would double it.
    let most = span.round() as i64 + 2;
    assert!(
        sent <= most,
        "sent {sent} over {span}s, at most {most}"
    );
}

/// The jobs the schedule sent to `q`: how many, in how many distinct seconds, and the seconds
/// between the first and the last.
async fn lease_sends(boss: &PgBoss) -> (i64, i64, f64) {
    let schema = boss.schema();
    sqlx::query_as(AssertSqlSafe(format!(
        "SELECT count(*), count(DISTINCT date_trunc('second', created_on)), \
         coalesce(extract(epoch FROM max(created_on) - min(created_on))::float8, 0) \
         FROM {schema}.job WHERE name = 'q'"
    )))
    .fetch_one(boss.pool())
    .await
    .unwrap()
}

/// A clock frozen at one instant.
#[derive(Debug)]
struct FrozenClock(Mutex<Timestamp>);

impl Clock for FrozenClock {
    fn now(&self) -> Timestamp {
        *self.0.lock().unwrap()
    }
}

#[tokio::test]
async fn previews_start_from_the_configured_clock() {
    let instant = "2030-06-01T12:00:30Z".parse::<Timestamp>().unwrap();
    let clock = Arc::new(FrozenClock(Mutex::new(instant)));
    let boss = common::fresh_boss_with("sch_clock", |builder| {
        builder.clock(clock)
    })
    .await;
    let next = boss
        .preview_schedule_with(
            "* * * * *",
            PreviewOptions::default().count(1),
        )
        .unwrap();
    assert_eq!(
        next,
        vec!["2030-06-01T12:01:00Z".parse::<Timestamp>().unwrap()]
    );
}

//! Start, stop, the LISTEN/NOTIFY listener and the events they report.

mod common;

use std::{num::NonZeroU32, time::Duration};

use pg_boss::{
    Event, JobTarget, JobUpdate, PgBoss, QueueOptions, SendOptions, StartAfter, StartOptions,
    WorkOptions,
};
use serde_json::{Value, json};
use sqlx::postgres::PgPoolOptions;
use tokio::sync::broadcast::{Receiver, error::RecvError};

/// The schema version this crate installs.
const RELEASE_SCHEMA_VERSION: i64 = 49;

async fn next_matching(events: &mut Receiver<Event>, wanted: impl Fn(&Event) -> bool) -> Event {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            match events.recv().await {
                Ok(event) if wanted(&event) => return event,
                Ok(_) | Err(RecvError::Lagged(_)) => continue,
                Err(error) => panic!("event stream ended: {error}"),
            }
        }
    })
    .await
    .expect("event did not arrive")
}

fn is_warning(event: &Event, wanted: &str) -> bool {
    matches!(event, Event::Warning { kind, .. } if kind == wanted)
}

/// A client on a pool whose server does not answer, so every start attempt fails fast.
fn unreachable_boss() -> PgBoss {
    let pool = PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(300))
        .connect_lazy("postgres://postgres:postgres@127.0.0.1:1/none")
        .unwrap();
    PgBoss::builder()
        .pool(pool)
        .schema("lc_unreachable")
        .supervise(false)
        .schedule(false)
        .listen_notify(false)
        .register_instance(false)
        .build()
        .unwrap()
}

#[tokio::test]
async fn reports_how_many_attempts_the_listener_took() {
    let pool = common::pool().await;
    common::drop_schema(&pool, "lc_listening").await;
    let boss = PgBoss::builder()
        .pool(pool)
        .schema("lc_listening")
        .supervise(false)
        .schedule(false)
        .build()
        .unwrap();
    let mut events = boss.events();
    boss.start().await.unwrap();

    let event = next_matching(&mut events, |event| {
        matches!(event, Event::Listening { .. })
    })
    .await;
    assert!(matches!(
        event,
        Event::Listening { attempts: 1 }
    ));
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn updating_a_deferred_job_to_now_wakes_a_listening_worker() {
    let pool = common::pool().await;
    common::drop_schema(&pool, "lc_update_notify").await;
    let listener = PgBoss::builder()
        .pool(pool)
        .schema("lc_update_notify")
        .supervise(false)
        .schedule(false)
        .build()
        .unwrap();
    let mut events = listener.events();
    listener.start().await.unwrap();
    listener
        .create_queue(
            "q",
            QueueOptions::builder().notify(true).build().unwrap(),
        )
        .await
        .unwrap();
    next_matching(&mut events, |event| {
        matches!(event, Event::Listening { .. })
    })
    .await;
    let sender = common::another_boss("lc_update_notify", |builder| builder).await;
    let id = sender
        .send(
            "q",
            None,
            SendOptions::builder()
                .start_after(StartAfter::Delay(Duration::from_secs(
                    3600,
                )))
                .build()
                .unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    let (done, mut handled) = tokio::sync::mpsc::unbounded_channel();
    listener
        .work(
            "q",
            WorkOptions::builder()
                .polling_interval(Duration::from_secs(60))
                .notify_polling_interval(Duration::from_secs(60))
                .build()
                .unwrap(),
            move |jobs| {
                let done = done.clone();
                async move {
                    jobs.iter().for_each(|job| {
                        let _ = done.send(job.id());
                    });
                    Ok(Value::Null)
                }
            },
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;

    sender
        .update(
            "q",
            JobTarget::Id(id),
            JobUpdate::builder()
                .start_after(StartAfter::Delay(Duration::ZERO))
                .build()
                .unwrap(),
        )
        .await
        .unwrap();

    let woke = tokio::time::timeout(Duration::from_secs(10), handled.recv()).await;
    assert_eq!(woke.ok().flatten(), Some(id));
    listener.stop().await.unwrap();
}

#[tokio::test]
async fn concurrent_upserts_of_one_key_create_a_single_job() {
    let boss = common::fresh_boss("lc_upsert_race").await;
    boss.create_queue(
        "q",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    let racers = (0..8).map(|n| {
        let boss = boss.clone();
        tokio::spawn(async move {
            boss.upsert(
                "q",
                JobTarget::key("k"),
                JobUpdate::builder()
                    .data(json!({ "n": n }))
                    .build()
                    .unwrap(),
            )
            .await
        })
    });
    let mut results = Vec::new();
    for racer in racers.collect::<Vec<_>>() {
        results.push(racer.await.unwrap().unwrap());
    }

    let inserted: usize = results.iter().map(|result| result.inserted).sum();
    let updated: usize = results.iter().map(|result| result.updated).sum();
    assert_eq!((inserted, updated), (1, 7));
    let ids: std::collections::HashSet<_> = results
        .iter()
        .flat_map(|result| result.jobs.clone())
        .collect();
    assert_eq!(ids.len(), 1);
}

#[tokio::test]
async fn stopping_twice_reports_one_stop() {
    let boss = common::fresh_boss("lc_stop_twice").await;
    let mut events = boss.events();
    boss.stop().await.unwrap();
    boss.stop().await.unwrap();

    let stops = std::iter::from_fn(|| events.try_recv().ok())
        .filter(|event| matches!(event, Event::Stopped))
        .count();
    assert_eq!(stops, 1);
}

#[tokio::test]
async fn a_newer_schema_in_the_database_raises_a_warning() {
    let pool = common::pool().await;
    let installed = common::fresh_boss("lc_schema_newer").await;
    installed.stop().await.unwrap();
    common::execute(
        &pool,
        format!(
            "UPDATE lc_schema_newer.version SET version = {}",
            RELEASE_SCHEMA_VERSION + 1
        ),
    )
    .await;
    let boss = PgBoss::builder()
        .pool(pool)
        .schema("lc_schema_newer")
        .supervise(false)
        .schedule(false)
        .listen_notify(false)
        .build()
        .unwrap();
    let mut events = boss.events();

    let previous = boss.start().await.unwrap();

    assert_eq!(
        previous,
        Some(RELEASE_SCHEMA_VERSION as i32 + 1)
    );
    let Event::Warning { data, .. } = next_matching(&mut events, |event| {
        is_warning(event, "schema_newer")
    })
    .await
    else {
        unreachable!()
    };
    assert_eq!(
        data,
        json!({
            "type": "schema_newer",
            "schemaVersion": RELEASE_SCHEMA_VERSION + 1,
            "releaseSchemaVersion": RELEASE_SCHEMA_VERSION,
        })
    );
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn start_tries_again_and_warns_once() {
    let boss = unreachable_boss();
    let mut events = boss.events();

    let started = boss
        .start_with(StartOptions::default().attempts(NonZeroU32::new(3).unwrap()))
        .await;

    assert!(started.is_err());
    let warnings: Vec<Value> = std::iter::from_fn(|| events.try_recv().ok())
        .filter_map(|event| match event {
            Event::Warning { kind, data, .. } if kind == "start_retry" => Some(data),
            _ => None,
        })
        .collect();
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0]["attempts"], json!(3));
    assert!(warnings[0]["error"].is_string());
}

#[tokio::test]
async fn stop_interrupts_a_start_waiting_to_try_again() {
    let boss = unreachable_boss();
    let mut events = boss.events();
    let starting = tokio::spawn({
        let boss = boss.clone();
        async move {
            boss.start_with(StartOptions::default().attempts(NonZeroU32::new(10).unwrap()))
                .await
        }
    });
    next_matching(&mut events, |event| {
        is_warning(event, "start_retry")
    })
    .await;

    let begun = tokio::time::Instant::now();
    boss.stop().await.unwrap();

    let started = tokio::time::timeout(Duration::from_secs(5), starting)
        .await
        .expect("start must give up once stopped")
        .unwrap();
    assert!(started.is_err());
    assert!(begun.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn warning_events_carry_the_data_a_persisted_warning_keeps() {
    let boss = common::fresh_boss_with("lc_warning_data", |builder| {
        builder.persist_warnings(true).warning_queue_size(2)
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
    let mut events = boss.events();

    boss.supervise().await.unwrap();

    let Event::Warning { data, .. } = next_matching(&mut events, |event| {
        is_warning(event, "queue_backlog")
    })
    .await
    else {
        unreachable!()
    };
    assert_eq!(
        data,
        json!({"name": "q", "queuedCount": 3, "warningQueueSize": 0})
    );
}

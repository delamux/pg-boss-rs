//! A worker with a circuit breaker stops fetching while a service is unavailable and comes back
//! on its own once a probe finds the service answering.

mod common;

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use pg_boss::{
    CircuitBreaker, Event, HandlerError, JobId, JobState, PgBoss, QueueName, QueueOptions,
    Unavailable, WorkOptions,
};
use serde_json::{Value, json};

const AN_HOUR: Duration = Duration::from_secs(3600);
// A deadline, not a wait: the checks return as soon as they pass, so a generous one only helps
// a slow run under load and never hides a job that is stuck.
const PATIENCE: Duration = Duration::from_secs(30);

async fn boss_with_queue(schema: &str) -> PgBoss {
    let boss = common::fresh_boss(schema).await;
    boss.create_queue("q", QueueOptions::default())
        .await
        .unwrap();
    boss
}

async fn send(boss: &PgBoss, count: usize) -> Vec<JobId> {
    let mut ids = Vec::new();
    for n in 0..count {
        let id = boss.send("q", json!({"n": n})).await.unwrap().unwrap();
        ids.push(id);
    }
    ids
}

fn breaking_after(failures: u32, cool_down: Duration) -> WorkOptions {
    WorkOptions::builder()
        .polling_interval(Duration::from_millis(500))
        .circuit_breaker(CircuitBreaker::new(failures, cool_down).unwrap())
        .build()
        .unwrap()
}

async fn in_state(boss: &PgBoss, ids: &[JobId], state: JobState) -> usize {
    let mut count = 0;
    for id in ids {
        let job = boss.find_job("q", *id).await.unwrap().unwrap();
        count += usize::from(job.state() == state);
    }
    count
}

fn queue() -> QueueName {
    QueueName::try_from("q").unwrap()
}

#[tokio::test]
async fn an_open_circuit_leaves_the_rest_of_the_queue_untouched() {
    let boss = boss_with_queue("circuit_opens").await;
    let ids = send(&boss, 10).await;
    let mut events = boss.events();
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    boss.work(
        "q",
        breaking_after(3, AN_HOUR),
        move |_jobs| {
            counted.fetch_add(1, Ordering::SeqCst);
            async {
                Err::<Value, HandlerError>(
                    Unavailable::new("resend is down")
                        .retry_after(AN_HOUR)
                        .into(),
                )
            }
        },
    )
    .await
    .unwrap();
    let opened = common::next_matching(&mut events, |event| {
        matches!(event, Event::CircuitOpened { .. })
    })
    .await;
    assert_eq!(
        opened,
        Event::CircuitOpened {
            queue: queue(),
            cool_down: AN_HOUR,
        }
    );
    tokio::time::sleep(Duration::from_secs(2)).await;
    boss.stop().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(
        in_state(&boss, &ids, JobState::Created).await,
        7
    );
}

#[tokio::test]
async fn a_probe_that_finds_the_service_back_closes_the_circuit() {
    let boss = boss_with_queue("circuit_closes").await;
    let ids = send(&boss, 5).await;
    let mut events = boss.events();
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    boss.work(
        "q",
        breaking_after(2, Duration::from_secs(1)),
        move |_jobs| {
            let call = counted.fetch_add(1, Ordering::SeqCst);
            async move {
                if call < 2 {
                    return Err::<Value, HandlerError>(
                        Unavailable::new("resend is down")
                            .retry_after(Duration::ZERO)
                            .into(),
                    );
                }
                Ok(Value::Null)
            }
        },
    )
    .await
    .unwrap();
    let closed = common::next_matching(&mut events, |event| {
        matches!(event, Event::CircuitClosed { .. })
    })
    .await;
    assert_eq!(
        closed,
        Event::CircuitClosed { queue: queue() }
    );
    let all_done = common::eventually(PATIENCE, || async {
        in_state(&boss, &ids, JobState::Completed).await == ids.len()
    })
    .await;
    let completed = in_state(&boss, &ids, JobState::Completed).await;
    boss.stop().await.unwrap();
    let calls = calls.load(Ordering::SeqCst);
    assert!(
        all_done,
        "completed {completed} of {} after {calls} calls",
        ids.len()
    );
    assert_eq!(calls, 7);
}

#[tokio::test]
async fn loops_sharing_a_circuit_send_a_single_probe_per_cool_down() {
    let boss = boss_with_queue("circuit_one_probe").await;
    send(&boss, 40).await;
    let mut events = boss.events();
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let options = WorkOptions::builder()
        .polling_interval(Duration::from_millis(500))
        .local_concurrency(4)
        .circuit_breaker(CircuitBreaker::new(1, Duration::from_secs(1)).unwrap())
        .build()
        .unwrap();
    boss.work("q", options, move |_jobs| {
        counted.fetch_add(1, Ordering::SeqCst);
        async {
            Err::<Value, HandlerError>(
                Unavailable::new("resend is down")
                    .retry_after(AN_HOUR)
                    .into(),
            )
        }
    })
    .await
    .unwrap();
    common::next_matching(&mut events, |event| {
        matches!(event, Event::CircuitOpened { .. })
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let before = calls.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(2600)).await;
    let probes = calls.load(Ordering::SeqCst) - before;
    boss.stop().await.unwrap();
    assert!(
        probes <= 3,
        "{probes} probes in two cool downs"
    );
}

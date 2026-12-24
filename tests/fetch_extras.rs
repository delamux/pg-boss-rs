//! Fetch with group options past the window, detailed workers, and worker control by id.

mod common;

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use pg_boss::{
    FetchOptions, GroupConcurrency, JobGroup, JobState, OffWorkOptions, PgBoss, QueueOptions,
    SendOptions, WorkOptions,
};
use serde_json::{Value, json};

const PATIENCE: Duration = Duration::from_secs(5);
/// More than a group window reads for a batch of one.
const BACKLOG: usize = 600;

fn in_group(id: &str) -> SendOptions {
    SendOptions::builder()
        .group(JobGroup::new(id))
        .build()
        .unwrap()
}

/// A backlog in group `a` big enough to fill the window, then one job in group `b`.
async fn backlog_then_other_group(boss: &PgBoss) {
    boss.insert(
        "q",
        (0..BACKLOG).map(|index| {
            (
                Some(json!({ "index": index })),
                in_group("a"),
            )
        }),
    )
    .await
    .unwrap();
    boss.send_with(
        "q",
        json!({ "group": "b" }),
        in_group("b"),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_skipped_backlog_past_the_window_does_not_hide_other_groups() {
    let boss = common::boss_with_queue("fx_hop_ignore").await;
    backlog_then_other_group(&boss).await;
    let options = FetchOptions::builder()
        .batch_size(1)
        .ignore_groups(["a"])
        .build()
        .unwrap();
    let jobs = boss.fetch("q", options).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].group_id(), Some("b"));
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn a_full_group_past_the_window_does_not_hide_other_groups() {
    let boss = common::boss_with_queue("fx_hop_limit").await;
    backlog_then_other_group(&boss).await;
    let limited = || {
        FetchOptions::builder()
            .batch_size(1)
            .group_concurrency(GroupConcurrency::new(1).unwrap())
            .build()
            .unwrap()
    };
    let first = boss.fetch("q", limited()).await.unwrap();
    assert_eq!(first[0].group_id(), Some("a"));
    // The first short fetch scans everything.
    let second = boss.fetch("q", limited()).await.unwrap();
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].group_id(), Some("b"));
    // The full scan ran a moment ago and claimed a grouped job, so this one hops.
    boss.send_with(
        "q",
        json!({ "group": "c" }),
        in_group("c"),
    )
    .await
    .unwrap();
    let third = boss.fetch("q", limited()).await.unwrap();
    assert_eq!(third.len(), 1);
    assert_eq!(third[0].group_id(), Some("c"));
    let fourth = boss.fetch("q", limited()).await.unwrap();
    assert!(fourth.is_empty());
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn racing_fetches_never_run_a_group_past_its_limit() {
    let boss = common::boss_with_queue("fx_race").await;
    boss.insert(
        "q",
        (0..20).map(|_| (None, in_group("solo"))),
    )
    .await
    .unwrap();
    let fetches = (0..10).map(|_| {
        let boss = boss.clone();
        tokio::spawn(async move {
            let options = FetchOptions::builder()
                .batch_size(2)
                .group_concurrency(GroupConcurrency::new(1).unwrap())
                .build()
                .unwrap();
            boss.fetch("q", options).await.unwrap().len()
        })
    });
    let claimed: usize = futures_sum(fetches).await;
    assert_eq!(claimed, 1);
    let active = boss
        .find_jobs("q", Default::default())
        .await
        .unwrap()
        .into_iter()
        .filter(|job| job.state() == JobState::Active)
        .count();
    assert_eq!(active, 1);
    boss.stop().await.unwrap();
}

async fn futures_sum(tasks: impl Iterator<Item = tokio::task::JoinHandle<usize>>) -> usize {
    let mut total = 0;
    for task in tasks.collect::<Vec<_>>() {
        total += task.await.unwrap();
    }
    total
}

#[tokio::test]
async fn a_detailed_worker_gets_every_stored_field() {
    let boss = common::boss_with_queue("fx_detailed").await;
    let options = SendOptions::builder().priority(7).build().unwrap();
    boss.send_with("q", json!({ "x": 1 }), options)
        .await
        .unwrap();
    let seen = Arc::new(std::sync::Mutex::new(None));
    let sink = seen.clone();
    boss.work_detailed(
        "q",
        WorkOptions::builder()
            .polling_interval(Duration::from_millis(500))
            .build()
            .unwrap(),
        move |jobs| {
            let sink = sink.clone();
            async move {
                let job = &jobs[0];
                *sink.lock().unwrap() = Some((
                    job.state(),
                    job.priority(),
                    job.job().data().clone(),
                ));
                Ok(Value::Null)
            }
        },
    )
    .await
    .unwrap();
    assert!(
        common::eventually(PATIENCE, || async {
            seen.lock().unwrap().is_some()
        })
        .await
    );
    let (state, priority, data) = seen.lock().unwrap().clone().unwrap();
    assert_eq!(state, JobState::Active);
    assert_eq!(priority, 7);
    assert_eq!(data, json!({ "x": 1 }));
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn off_work_without_waiting_returns_while_the_handler_runs() {
    let boss = common::boss_with_queue("fx_off_nowait").await;
    boss.send("q", None).await.unwrap();
    let started = Arc::new(AtomicBool::new(false));
    let flag = started.clone();
    boss.work(
        "q",
        WorkOptions::builder()
            .polling_interval(Duration::from_millis(500))
            .build()
            .unwrap(),
        move |_| {
            let flag = flag.clone();
            async move {
                flag.store(true, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_secs(2)).await;
                Ok(Value::Null)
            }
        },
    )
    .await
    .unwrap();
    assert!(
        common::eventually(PATIENCE, || async {
            started.load(Ordering::SeqCst)
        })
        .await
    );
    let began = std::time::Instant::now();
    boss.off_work_with("q", OffWorkOptions::default().no_wait())
        .await
        .unwrap();
    assert!(began.elapsed() < Duration::from_secs(1));
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn notify_worker_by_id_wakes_that_worker() {
    let boss = common::boss_with_queue("fx_notify_id").await;
    let handled = Arc::new(AtomicUsize::new(0));
    let count = handled.clone();
    let id = boss
        .work(
            "q",
            WorkOptions::builder()
                .polling_interval(Duration::from_secs(60))
                .build()
                .unwrap(),
            move |_| {
                let count = count.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok(Value::Null)
                }
            },
        )
        .await
        .unwrap();
    // Let the first, empty fetch pass, so the worker sleeps out its long poll.
    tokio::time::sleep(Duration::from_millis(300)).await;
    boss.send("q", None).await.unwrap();
    boss.notify_worker_by_id(id);
    assert!(
        common::eventually(PATIENCE, || async {
            handled.load(Ordering::SeqCst) == 1
        })
        .await
    );
    boss.stop().await.unwrap();
}

fn counting_worker(
    count: Arc<AtomicUsize>,
) -> impl Fn(Vec<pg_boss::Job>) -> std::future::Ready<Result<Value, pg_boss::HandlerError>> {
    move |_| {
        count.fetch_add(1, Ordering::SeqCst);
        std::future::ready(Ok(Value::Null))
    }
}

#[tokio::test]
async fn off_work_with_one_worker_stops_only_that_one() {
    let boss = common::boss_with_queue("fx_off_work_id").await;
    let fast = WorkOptions::builder()
        .polling_interval(Duration::from_millis(500))
        .build()
        .unwrap();
    let stopped = Arc::new(AtomicUsize::new(0));
    let kept = Arc::new(AtomicUsize::new(0));
    let id = boss
        .work(
            "q",
            fast.clone(),
            counting_worker(stopped.clone()),
        )
        .await
        .unwrap();
    boss.work("q", fast, counting_worker(kept.clone()))
        .await
        .unwrap();

    boss.off_work_with(
        "q",
        OffWorkOptions::default().worker(id),
    )
    .await
    .unwrap();
    for _ in 0..3 {
        boss.send("q", None).await.unwrap();
    }

    assert!(
        common::eventually(PATIENCE, || async {
            kept.load(Ordering::SeqCst) == 3
        })
        .await
    );
    assert_eq!(stopped.load(Ordering::SeqCst), 0);
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn queues_named_returns_only_those_named() {
    let boss = common::boss_with_queue("fx_queues_named").await;
    for name in ["a", "b"] {
        boss.create_queue(name, QueueOptions::default())
            .await
            .unwrap();
    }
    let mut names: Vec<String> = boss
        .queues_named(&["a", "q", "missing"])
        .await
        .unwrap()
        .iter()
        .map(|queue| queue.name().to_string())
        .collect();
    names.sort();
    assert_eq!(names, vec!["a", "q"]);
    boss.stop().await.unwrap();
}

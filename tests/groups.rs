mod common;

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use pg_boss::{
    FetchOptions, GroupConcurrency, JobGroup, PgBoss, QueueOptions, SendOptions, WorkOptions,
};
use serde_json::{Value, json};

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

fn in_group(id: &str, tier: Option<&str>) -> SendOptions {
    let group = match tier {
        Some(tier) => JobGroup::with_tier(id, tier),
        None => JobGroup::new(id),
    };
    SendOptions::builder().group(group).build().unwrap()
}

fn batch(size: u32) -> pg_boss::FetchOptionsBuilder {
    FetchOptions::builder().batch_size(size)
}

#[tokio::test]
async fn fetch_respects_a_priority_range() {
    let boss = boss_with_queue("groups_priority").await;
    for priority in [1, 5, 10] {
        let options = SendOptions::builder().priority(priority).build().unwrap();
        boss.send("q", json!({"p": priority}), options)
            .await
            .unwrap();
    }
    let middle = boss
        .fetch(
            "q",
            batch(10).min_priority(2).max_priority(9).build().unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        middle
            .iter()
            .map(|job| job.data()["p"].clone())
            .collect::<Vec<_>>(),
        vec![json!(5)]
    );
    assert!(
        FetchOptions::builder()
            .min_priority(3)
            .max_priority(2)
            .build()
            .is_err()
    );
}

#[tokio::test]
async fn global_group_limit_counts_running_jobs() {
    let boss = boss_with_queue("groups_global").await;
    for _ in 0..3 {
        boss.send("q", None, in_group("tenant-a", None))
            .await
            .unwrap();
    }
    boss.send("q", None, in_group("tenant-b", None))
        .await
        .unwrap();
    let limit = || {
        batch(10)
            .group_concurrency(GroupConcurrency::new(2).unwrap())
            .build()
            .unwrap()
    };

    let first = boss.fetch("q", limit()).await.unwrap();
    let per_group = |jobs: &[pg_boss::Job], group: &str| {
        jobs.iter()
            .filter(|job| job.group_id() == Some(group))
            .count()
    };
    assert_eq!(
        (
            per_group(&first, "tenant-a"),
            per_group(&first, "tenant-b")
        ),
        (2, 1)
    );
    assert!(boss.fetch("q", limit()).await.unwrap().is_empty());

    boss.complete("q", &[first[0].id()], None).await.unwrap();
    assert_eq!(
        boss.fetch("q", limit()).await.unwrap().len(),
        1
    );
}

#[tokio::test]
async fn tiers_raise_the_limit_for_their_groups() {
    let boss = boss_with_queue("groups_tiers").await;
    for _ in 0..3 {
        boss.send("q", None, in_group("big", Some("gold")))
            .await
            .unwrap();
        boss.send("q", None, in_group("small", None)).await.unwrap();
    }
    let limits = GroupConcurrency::with_tiers(
        1,
        BTreeMap::from([("gold".to_string(), 3)]),
    )
    .unwrap();
    let jobs = boss
        .fetch(
            "q",
            batch(10).group_concurrency(limits).build().unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        jobs.iter()
            .filter(|job| job.group_id() == Some("big"))
            .count(),
        3
    );
    assert_eq!(
        jobs.iter()
            .filter(|job| job.group_id() == Some("small"))
            .count(),
        1
    );
}

#[tokio::test]
async fn ignore_groups_skips_them() {
    let boss = boss_with_queue("groups_ignore").await;
    boss.send("q", None, in_group("skip", None)).await.unwrap();
    boss.send("q", None, in_group("keep", None)).await.unwrap();
    let jobs = boss
        .fetch(
            "q",
            batch(10).ignore_groups(["skip"]).build().unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].group_id(), Some("keep"));
}

#[tokio::test]
async fn local_group_limit_caps_concurrent_handlers() {
    let boss = boss_with_queue("groups_local").await;
    for _ in 0..6 {
        boss.send("q", None, in_group("tenant", None))
            .await
            .unwrap();
    }
    let running = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(AtomicUsize::new(0));
    let options = WorkOptions::builder()
        .local_concurrency(4)
        .polling_interval(Duration::from_millis(500))
        .local_group_concurrency(GroupConcurrency::new(2).unwrap())
        .build()
        .unwrap();
    let (running_in, peak_in, done_in) = (
        running.clone(),
        peak.clone(),
        done.clone(),
    );
    boss.work("q", options, move |_jobs| {
        let (running, peak, done) = (
            running_in.clone(),
            peak_in.clone(),
            done_in.clone(),
        );
        async move {
            let now = running.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(now, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(300)).await;
            running.fetch_sub(1, Ordering::SeqCst);
            done.fetch_add(1, Ordering::SeqCst);
            Ok(Value::Null)
        }
    })
    .await
    .unwrap();
    common::eventually(Duration::from_secs(15), || async {
        done.load(Ordering::SeqCst) == 6
    })
    .await;
    assert!(
        peak.load(Ordering::SeqCst) <= 2,
        "peak {}",
        peak.load(Ordering::SeqCst)
    );
    boss.stop().await.unwrap();
}

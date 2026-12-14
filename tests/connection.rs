//! Statements on a connection the caller holds (upstream `ConnectionOptions.db`): they join the
//! caller's transaction, and commit or roll back with it.

mod common;

use std::time::Duration;

use pg_boss::{
    FetchOptions, FindJobs, FlowJob, JobAttempt, JobState, JobTarget, JobUpdate, QueueOptions,
    ScheduleOptions, SendOptions,
};
use serde_json::json;

fn retrying() -> QueueOptions {
    QueueOptions::builder()
        .retry_limit(3)
        .retry_delay(Duration::ZERO)
        .build()
        .unwrap()
}

#[tokio::test]
async fn a_rollback_undoes_send_complete_and_schedule() {
    let boss = common::fresh_boss("cn_rollback").await;
    boss.create_queue("q", QueueOptions::default())
        .await
        .unwrap();
    let existing = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    let fetched = boss.fetch("q", FetchOptions::default()).await.unwrap();

    let mut tx = boss.pool().begin().await.unwrap();
    let sent = boss
        .on(&mut tx)
        .send(
            "q",
            json!({"n": 1}),
            SendOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    let completed = boss
        .on(&mut tx)
        .complete("q", &fetched, None)
        .await
        .unwrap();
    assert_eq!(completed.affected, 1);
    boss.on(&mut tx)
        .schedule(
            "q",
            "0 9 * * *",
            None,
            ScheduleOptions::default(),
        )
        .await
        .unwrap();
    let seen = boss.on(&mut tx).get_job_by_id("q", sent).await.unwrap();
    assert!(
        seen.is_some(),
        "the transaction sees its own send"
    );
    tx.rollback().await.unwrap();

    assert!(boss.get_job_by_id("q", sent).await.unwrap().is_none());
    let job = boss.get_job_by_id("q", existing).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Active);
    assert!(
        boss.get_schedules(None, None, None)
            .await
            .unwrap()
            .is_empty()
    );
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn a_commit_keeps_send_complete_and_schedule() {
    let boss = common::fresh_boss("cn_commit").await;
    boss.create_queue("q", QueueOptions::default())
        .await
        .unwrap();
    let existing = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    let fetched = boss.fetch("q", FetchOptions::default()).await.unwrap();

    let mut tx = boss.pool().begin().await.unwrap();
    let mut scoped = boss.on(&mut tx);
    let sent = scoped
        .send(
            "q",
            json!({"n": 1}),
            SendOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    scoped
        .complete("q", &fetched, json!({"ok": true}))
        .await
        .unwrap();
    scoped
        .schedule(
            "q",
            "0 9 * * *",
            None,
            ScheduleOptions::default(),
        )
        .await
        .unwrap();
    tx.commit().await.unwrap();

    assert!(boss.get_job_by_id("q", sent).await.unwrap().is_some());
    let job = boss.get_job_by_id("q", existing).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Completed);
    assert_eq!(
        boss.get_schedules(None, None, None).await.unwrap().len(),
        1
    );
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn a_fenced_complete_in_a_caller_transaction_skips_a_stale_attempt() {
    let boss = common::fresh_boss("cn_fenced").await;
    boss.create_queue("q", retrying()).await.unwrap();
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    let first = boss.fetch("q", FetchOptions::default()).await.unwrap();
    boss.fail("q", &first, None).await.unwrap();
    let second = boss.fetch("q", FetchOptions::default()).await.unwrap();

    let mut tx = boss.pool().begin().await.unwrap();
    let mut scoped = boss.on(&mut tx);
    let stale = scoped.complete("q", &first, None).await.unwrap();
    assert_eq!(stale.affected, 0);
    assert_eq!(stale.settled, Some(vec![]));
    let current = scoped
        .complete(
            "q",
            JobAttempt {
                id,
                retry_count: second[0].retry_count(),
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(current.settled, Some(vec![id]));
    tx.commit().await.unwrap();

    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Completed);
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn fetch_claims_commit_with_the_caller() {
    let boss = common::fresh_boss("cn_fetch").await;
    boss.create_queue("q", QueueOptions::default())
        .await
        .unwrap();
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();

    let mut tx = boss.pool().begin().await.unwrap();
    let claimed = boss
        .on(&mut tx)
        .fetch("q", FetchOptions::default())
        .await
        .unwrap();
    assert_eq!(claimed[0].id(), id);
    tx.rollback().await.unwrap();
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(
        job.state(),
        JobState::Created,
        "the rollback undid the claim"
    );

    let mut tx = boss.pool().begin().await.unwrap();
    let claimed = boss
        .on(&mut tx)
        .fetch("q", FetchOptions::default())
        .await
        .unwrap();
    boss.on(&mut tx)
        .complete("q", &claimed, None)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Completed);
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn the_other_commands_join_the_transaction() {
    let boss = common::fresh_boss("cn_commands").await;
    boss.create_queue("q", retrying()).await.unwrap();
    boss.create_queue("other", QueueOptions::default())
        .await
        .unwrap();
    let ids = boss
        .insert(
            "q",
            [
                (None, SendOptions::default()),
                (None, SendOptions::default()),
            ],
        )
        .await
        .unwrap();
    boss.cancel("q", &ids[..1]).await.unwrap();

    let mut tx = boss.pool().begin().await.unwrap();
    let mut scoped = boss.on(&mut tx);
    let inserted = scoped
        .insert("q", [(None, SendOptions::default())])
        .await
        .unwrap();
    assert_eq!(inserted.len(), 1);
    assert_eq!(
        scoped.resume("q", &ids[..1]).await.unwrap().affected,
        1
    );
    assert_eq!(
        scoped.cancel("q", &ids[1..]).await.unwrap().affected,
        1
    );
    assert_eq!(
        scoped.delete_job("q", &inserted).await.unwrap().affected,
        1
    );
    let changes = JobUpdate::builder().priority(4).build().unwrap();
    assert_eq!(
        scoped
            .update("q", JobTarget::Id(ids[0]), changes)
            .await
            .unwrap(),
        vec![ids[0]]
    );
    let upsert = JobUpdate::builder().priority(2).build().unwrap();
    let upserted = scoped
        .upsert("q", JobTarget::key("k"), upsert)
        .await
        .unwrap();
    assert_eq!(upserted.inserted, 1);
    let flow = scoped
        .flow(vec![
            FlowJob::new("a", "other"),
            FlowJob::new("b", "other").depends_on(["a"]),
        ])
        .await
        .unwrap();
    let dependencies = scoped
        .get_dependencies("other", flow["b"], None, None)
        .await
        .unwrap();
    assert_eq!(dependencies.len(), 1);
    assert_eq!(dependencies[0].id, flow["a"]);
    let dependents = scoped
        .get_dependents("other", flow["a"], None, None)
        .await
        .unwrap();
    assert_eq!(dependents[0].id, flow["b"]);
    tx.rollback().await.unwrap();

    let cancelled = boss.get_job_by_id("q", ids[0]).await.unwrap().unwrap();
    assert_eq!(cancelled.state(), JobState::Cancelled);
    assert_eq!(cancelled.priority(), 0);
    let waiting = boss.get_job_by_id("q", ids[1]).await.unwrap().unwrap();
    assert_eq!(waiting.state(), JobState::Created);
    assert!(
        boss.get_job_by_id("q", inserted[0])
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        boss.get_job_by_id("q", upserted.jobs[0])
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        boss.get_job_by_id("other", flow["a"])
            .await
            .unwrap()
            .is_none()
    );
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn publish_and_settles_join_the_transaction() {
    let boss = common::fresh_boss("cn_publish").await;
    boss.create_queue("q", retrying()).await.unwrap();
    boss.subscribe("event", "q").await.unwrap();
    boss.send("q", None, SendOptions::default()).await.unwrap();
    let fetched = boss.fetch("q", FetchOptions::default()).await.unwrap();

    let mut tx = boss.pool().begin().await.unwrap();
    let mut scoped = boss.on(&mut tx);
    scoped
        .publish(
            "event",
            json!({"x": 1}),
            SendOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        scoped.touch("q", &fetched).await.unwrap().affected,
        1
    );
    assert_eq!(
        scoped.fail("q", &fetched, None).await.unwrap().affected,
        1
    );
    scoped.unschedule("q", "").await.unwrap();
    tx.commit().await.unwrap();

    let jobs = boss.find_jobs("q", FindJobs::default()).await.unwrap();
    let waiting = jobs
        .iter()
        .filter(|job| job.state() == JobState::Retry || job.state() == JobState::Created)
        .count();
    assert_eq!(
        waiting, 2,
        "the published job and the retry"
    );
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn retry_and_restore_join_the_transaction() {
    let boss = common::fresh_boss("cn_retry").await;
    boss.create_queue(
        "q",
        QueueOptions::builder().retry_limit(0).build().unwrap(),
    )
    .await
    .unwrap();
    let id = boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    let fetched = boss.fetch("q", FetchOptions::default()).await.unwrap();
    boss.fail("q", &fetched, None).await.unwrap();

    let mut tx = boss.pool().begin().await.unwrap();
    assert_eq!(
        boss.on(&mut tx).retry("q", &[id]).await.unwrap().affected,
        1
    );
    tx.rollback().await.unwrap();
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Failed);

    boss.retry("q", &[id]).await.unwrap();
    boss.fetch("q", FetchOptions::default()).await.unwrap();
    let mut tx = boss.pool().begin().await.unwrap();
    boss.on(&mut tx).restore("q", &[id]).await.unwrap();
    tx.commit().await.unwrap();
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Created);
    boss.stop().await.unwrap();
}

//! Job leases: a fetched job that is dropped unsettled fails at once instead of waiting to expire.

mod common;

use std::time::Duration;

use pg_boss::{FetchOptions, JobId, JobState, PgBoss, QueueOptions, SendOptions};
use serde_json::json;

const PATIENCE: Duration = Duration::from_secs(5);

async fn boss_with_job(schema: &str) -> (PgBoss, JobId) {
    let boss = common::fresh_boss(schema).await;
    let options = QueueOptions::builder()
        .retry_limit(1)
        .retry_delay(Duration::from_secs(60))
        .build()
        .unwrap();
    boss.create_queue("q", options).await.unwrap();
    let id = boss
        .send(
            "q",
            json!({"n": 1}),
            SendOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    (boss, id)
}

async fn state(boss: &PgBoss, id: JobId) -> JobState {
    boss.get_job_by_id("q", id).await.unwrap().unwrap().state()
}

async fn reaches(boss: &PgBoss, id: JobId, wanted: JobState) -> bool {
    common::eventually(PATIENCE, || async {
        state(boss, id).await == wanted
    })
    .await
}

#[tokio::test]
async fn a_lease_holds_the_fetched_job() {
    let (boss, id) = boss_with_job("lease_holds").await;
    let leases = boss.lease("q", FetchOptions::default()).await.unwrap();
    assert_eq!(leases.len(), 1);
    assert_eq!(leases[0].job().id(), id);
    assert_eq!(leases[0].job().data(), &json!({"n": 1}));
    assert_eq!(state(&boss, id).await, JobState::Active);
}

#[tokio::test]
async fn a_completed_lease_stays_completed() {
    let (boss, id) = boss_with_job("lease_complete").await;
    let mut leases = boss.lease("q", FetchOptions::default()).await.unwrap();
    let lease = leases.remove(0);
    lease.complete(json!({"done": true})).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Completed);
    assert_eq!(
        job.output(),
        Some(&json!({"done": true}))
    );
}

#[tokio::test]
async fn a_failed_lease_spends_a_retry() {
    let (boss, id) = boss_with_job("lease_fail").await;
    let lease = boss
        .lease("q", FetchOptions::default())
        .await
        .unwrap()
        .remove(0);
    lease.fail(json!({"message": "nope"})).await.unwrap();
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Retry);
    assert_eq!(
        job.output(),
        Some(&json!({"message": "nope"}))
    );
}

#[tokio::test]
async fn a_lease_dropped_unsettled_fails_its_job_at_once() {
    let (boss, id) = boss_with_job("lease_dropped").await;
    let leases = boss.lease("q", FetchOptions::default()).await.unwrap();
    drop(leases);
    assert!(reaches(&boss, id, JobState::Retry).await);
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(
        job.output().and_then(|output| output.get("name")),
        Some(&json!("LeaseDropped"))
    );
}

#[tokio::test]
async fn a_job_taken_out_of_its_lease_stays_active() {
    let (boss, id) = boss_with_job("lease_into_job").await;
    let lease = boss
        .lease("q", FetchOptions::default())
        .await
        .unwrap()
        .remove(0);
    let job = lease.into_job();
    assert_eq!(job.id(), id);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(state(&boss, id).await, JobState::Active);
}

#[tokio::test]
async fn a_dropped_lease_leaves_a_job_settled_elsewhere_alone() {
    let (boss, id) = boss_with_job("lease_settled_elsewhere").await;
    let leases = boss.lease("q", FetchOptions::default()).await.unwrap();
    boss.complete("q", id, None).await.unwrap();
    drop(leases);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        state(&boss, id).await,
        JobState::Completed
    );
}

#[tokio::test]
async fn a_lease_dropped_outside_the_runtime_does_not_panic() {
    let (boss, id) = boss_with_job("lease_no_runtime").await;
    let leases = boss.lease("q", FetchOptions::default()).await.unwrap();
    std::thread::spawn(move || drop(leases)).join().unwrap();
    assert_eq!(state(&boss, id).await, JobState::Active);
}

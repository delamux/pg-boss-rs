//! Payload codecs: a typed queue with a codec stores an envelope instead of the plain JSON, and
//! its fetch, lease and work read the payload back through the codec.

mod common;

use std::time::Duration;

use pg_boss::{
    CodecError, FetchOptions, HandlerError, JobState, PayloadCodec, PgBoss, QueueOptions,
    SendOptions, TypedJob, TypedQueue, WorkOptions,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const PATIENCE: Duration = Duration::from_secs(5);
const SECRET: &str = "ana@example.com";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Email {
    to: String,
}

fn email() -> Email {
    Email { to: SECRET.into() }
}

// A stand-in codec that flips every bit, so the stored bytes never show the payload.
struct Flip(&'static str);

impl PayloadCodec for Flip {
    fn name(&self) -> &str {
        self.0
    }

    fn encode(&self, bytes: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(bytes.iter().map(|byte| !byte).collect())
    }

    fn decode(&self, bytes: &[u8]) -> Result<Vec<u8>, CodecError> {
        self.encode(bytes)
    }
}

async fn boss_with_queue(schema: &str) -> (PgBoss, TypedQueue<Email>) {
    let boss = common::fresh_boss(schema).await;
    boss.create_queue(
        "q",
        QueueOptions::builder().retry_limit(0).build().unwrap(),
    )
    .await
    .unwrap();
    let queue = boss.queue::<Email>("q").unwrap().with_codec(Flip("flip"));
    (boss, queue)
}

async fn stored_data(boss: &PgBoss, id: pg_boss::JobId) -> Value {
    boss.get_job_by_id("q", id)
        .await
        .unwrap()
        .unwrap()
        .job()
        .data()
        .clone()
}

async fn settles_as(boss: &PgBoss, id: pg_boss::JobId, state: JobState) -> bool {
    common::eventually(PATIENCE, || async {
        boss.get_job_by_id("q", id)
            .await
            .unwrap()
            .is_some_and(|job| job.state() == state)
    })
    .await
}

#[tokio::test]
async fn a_queue_with_a_codec_stores_an_envelope_instead_of_the_payload() {
    let (boss, queue) = boss_with_queue("codec_envelope").await;
    let id = queue
        .send(&email(), SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    let stored = stored_data(&boss, id).await;
    assert_eq!(stored["$codec"], "flip");
    assert!(stored["payload"].is_string());
    assert!(!stored.to_string().contains(SECRET));
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn fetch_reads_the_payload_back_through_the_codec() {
    let (boss, queue) = boss_with_queue("codec_fetch").await;
    queue.send(&email(), SendOptions::default()).await.unwrap();
    let jobs = queue.fetch(FetchOptions::default()).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].data(), &email());
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn lease_reads_the_payload_back_through_the_codec() {
    let (boss, queue) = boss_with_queue("codec_lease").await;
    queue.send(&email(), SendOptions::default()).await.unwrap();
    let leases = queue.lease(FetchOptions::default()).await.unwrap();
    assert_eq!(leases.len(), 1);
    assert_eq!(leases[0].data(), &email());
    for lease in leases {
        lease.complete(None).await.unwrap();
    }
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn a_worker_receives_the_decoded_payload() {
    let (boss, queue) = boss_with_queue("codec_work").await;
    let id = queue
        .send(&email(), SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    queue
        .work(
            WorkOptions::default(),
            |jobs: Vec<TypedJob<Email>>| async move {
                assert_eq!(jobs[0].data(), &email());
                Ok::<_, HandlerError>(())
            },
        )
        .await
        .unwrap();
    assert!(settles_as(&boss, id, JobState::Completed).await);
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn a_plain_payload_on_a_queue_with_a_codec_fails_without_reaching_the_handler() {
    let (boss, queue) = boss_with_queue("codec_plain").await;
    let id = boss
        .send(
            "q",
            json!({"to": SECRET}),
            SendOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    queue
        .work(
            WorkOptions::default(),
            |_: Vec<TypedJob<Email>>| async {
                Err::<(), HandlerError>("the handler must not see a plain payload".into())
            },
        )
        .await
        .unwrap();
    assert!(settles_as(&boss, id, JobState::Failed).await);
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(
        job.output().unwrap()["name"],
        "PayloadError"
    );
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn a_payload_from_another_codec_is_failed_by_fetch() {
    let (boss, queue) = boss_with_queue("codec_other").await;
    let other = boss.queue::<Email>("q").unwrap().with_codec(Flip("other"));
    let id = other
        .send(&email(), SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    assert!(
        queue
            .fetch(FetchOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Failed);
    assert_eq!(
        job.output().unwrap()["name"],
        "PayloadError"
    );
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn a_flow_job_carries_the_encoded_payload() {
    let (boss, queue) = boss_with_queue("codec_flow").await;
    let first = queue.flow_job("first", &email()).unwrap();
    let second = queue
        .flow_job("second", &email())
        .unwrap()
        .depends_on(["first"]);
    let ids = boss.flow(vec![first, second]).await.unwrap();
    for reference in ["first", "second"] {
        assert_eq!(
            stored_data(&boss, ids[reference]).await["$codec"],
            "flip"
        );
    }
    let fetched = queue.fetch(FetchOptions::default()).await.unwrap();
    assert_eq!(fetched.len(), 1);
    assert_eq!(fetched[0].data(), &email());
    boss.stop().await.unwrap();
}

#[cfg(all(feature = "codec-zstd", feature = "codec-aes-gcm"))]
#[tokio::test]
async fn compressed_then_encrypted_payloads_round_trip_through_the_database() {
    use pg_boss::{AesGcm, Zstd};
    let boss = common::fresh_boss("codec_zstd_aes").await;
    boss.create_queue("q", QueueOptions::default())
        .await
        .unwrap();
    let key = [42; 32];
    let sealed = || Zstd::default().then(AesGcm::new("2026-12", &key).unwrap());
    let sender = boss.queue::<Email>("q").unwrap().with_codec(sealed());
    let id = sender
        .send(&email(), SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    let stored = stored_data(&boss, id).await;
    assert_eq!(stored["$codec"], "zstd+aes-256-gcm");
    assert!(!stored.to_string().contains(SECRET));
    let worker = boss.queue::<Email>("q").unwrap().with_codec(sealed());
    let jobs = worker.fetch(FetchOptions::default()).await.unwrap();
    assert_eq!(jobs[0].data(), &email());
    boss.stop().await.unwrap();
}

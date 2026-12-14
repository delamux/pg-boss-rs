mod common;

use std::time::Duration;

use pg_boss::{
    Error, FetchOptions, HandlerError, JobState, QueueOptions, SendOptions, TypedJob, WorkOptions,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

const PATIENCE: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Email {
    to: String,
    subject: String,
}

#[derive(Debug, Serialize)]
struct Receipt {
    delivered: bool,
}

#[tokio::test]
async fn round_trips_typed_payloads_and_outputs() {
    let boss = common::fresh_boss("typed_round_trip").await;
    boss.create_queue("q", QueueOptions::default())
        .await
        .unwrap();
    let email = Email {
        to: "ana@example.com".into(),
        subject: "hola".into(),
    };
    let id = boss
        .send_typed("q", &email, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    let sent = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(
        sent.job().data_as::<Email>().unwrap(),
        email
    );

    boss.work_typed(
        "q",
        WorkOptions::default(),
        |jobs: Vec<TypedJob<Email>>| async move {
            assert_eq!(jobs[0].data().subject, "hola");
            Ok::<_, HandlerError>(Receipt { delivered: true })
        },
    )
    .await
    .unwrap();
    let done = common::eventually(PATIENCE, || async {
        boss.get_job_by_id("q", id)
            .await
            .unwrap()
            .is_some_and(|job| job.state() == JobState::Completed)
    })
    .await;
    assert!(done);
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(
        job.output(),
        Some(&json!({"delivered": true}))
    );
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn an_invalid_payload_fails_without_reaching_the_handler() {
    let boss = common::fresh_boss("typed_invalid").await;
    boss.create_queue(
        "q",
        QueueOptions::builder().retry_limit(0).build().unwrap(),
    )
    .await
    .unwrap();
    let id = boss
        .send(
            "q",
            json!({"unexpected": true}),
            SendOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    boss.work_typed(
        "q",
        WorkOptions::default(),
        |_: Vec<TypedJob<Email>>| async {
            panic!("the handler must not see an invalid payload");
            #[allow(unreachable_code)]
            Ok::<_, HandlerError>(())
        },
    )
    .await
    .unwrap();
    let failed = common::eventually(PATIENCE, || async {
        boss.get_job_by_id("q", id)
            .await
            .unwrap()
            .is_some_and(|job| job.state() == JobState::Failed)
    })
    .await;
    assert!(failed);
    let job = boss.get_job_by_id("q", id).await.unwrap().unwrap();
    assert_eq!(
        job.output().unwrap()["name"],
        json!("PayloadError")
    );
    boss.stop().await.unwrap();
}

fn email() -> Email {
    Email {
        to: "ana@example.com".into(),
        subject: "hola".into(),
    }
}

#[tokio::test]
async fn a_typed_queue_sends_and_fetches_its_payload_type() {
    let boss = common::fresh_boss("typed_queue_fetch").await;
    boss.create_queue("emails", QueueOptions::default())
        .await
        .unwrap();
    let emails = boss.queue::<Email>("emails").unwrap();
    assert_eq!(emails.name().as_str(), "emails");
    let id = emails
        .send(&email(), SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    let fetched = emails.fetch(FetchOptions::default()).await.unwrap();
    assert_eq!(fetched.len(), 1);
    assert_eq!(fetched[0].id(), id);
    assert_eq!(fetched[0].data(), &email());
}

#[tokio::test]
async fn a_typed_queue_works_jobs_of_its_payload_type() {
    let boss = common::fresh_boss("typed_queue_work").await;
    boss.create_queue("emails", QueueOptions::default())
        .await
        .unwrap();
    let emails = boss.queue::<Email>("emails").unwrap();
    let id = emails
        .send(&email(), SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    emails
        .work(
            WorkOptions::default(),
            |jobs| async move {
                assert_eq!(jobs[0].data().subject, "hola");
                Ok::<_, HandlerError>(Receipt { delivered: true })
            },
        )
        .await
        .unwrap();
    let done = common::eventually(PATIENCE, || async {
        boss.get_job_by_id("emails", id)
            .await
            .unwrap()
            .is_some_and(|job| job.state() == JobState::Completed)
    })
    .await;
    assert!(done);
    boss.stop().await.unwrap();
}

#[tokio::test]
async fn fetching_a_typed_queue_fails_jobs_whose_payload_does_not_match() {
    let boss = common::fresh_boss("typed_queue_mismatch").await;
    boss.create_queue(
        "emails",
        QueueOptions::builder().retry_limit(0).build().unwrap(),
    )
    .await
    .unwrap();
    let id = boss
        .send(
            "emails",
            json!({"unexpected": true}),
            SendOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    let emails = boss.queue::<Email>("emails").unwrap();
    assert!(
        emails
            .fetch(FetchOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    let job = boss.get_job_by_id("emails", id).await.unwrap().unwrap();
    assert_eq!(job.state(), JobState::Failed);
    assert_eq!(
        job.output().unwrap()["name"],
        json!("PayloadError")
    );
}

#[tokio::test]
async fn a_typed_queue_needs_a_valid_name() {
    let boss = common::fresh_boss("typed_queue_name").await;
    assert!(matches!(
        boss.queue::<Email>(""),
        Err(Error::InvalidQueueName(_))
    ));
}

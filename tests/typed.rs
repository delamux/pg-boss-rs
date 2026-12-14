mod common;

use std::time::Duration;

use pg_boss::{HandlerError, JobState, QueueOptions, SendOptions, TypedJob, WorkOptions};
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

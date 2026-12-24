//! Typed flows: flow jobs built from typed queues, and dependents reading the typed outputs of the
//! jobs they waited for.

mod common;

use std::collections::BTreeMap;

use pg_boss::{Error, FetchOptions, JobId, Page, PgBoss, QueueOptions};
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct Order {
    order: u32,
}

#[derive(Debug, Deserialize, PartialEq)]
struct Charged {
    receipt: String,
}

#[derive(Debug, Deserialize, PartialEq)]
struct Packed {
    boxes: u32,
}

async fn boss_with_queues(schema: &str) -> PgBoss {
    let boss = common::fresh_boss(schema).await;
    for name in ["charge", "pack", "ship"] {
        boss.create_queue(name, QueueOptions::default())
            .await
            .unwrap();
    }
    boss
}

async fn order_flow(boss: &PgBoss) -> BTreeMap<String, JobId> {
    let charges = boss.queue::<Order>("charge").unwrap();
    let packs = boss.queue::<Order>("pack").unwrap();
    let ships = boss.queue::<Order>("ship").unwrap();
    let order = Order { order: 7 };
    boss.flow(vec![
        charges.flow_job("charge", &order).unwrap(),
        packs.flow_job("pack", &order).unwrap(),
        ships
            .flow_job("ship", &order)
            .unwrap()
            .depends_on(["charge", "pack"]),
    ])
    .await
    .unwrap()
}

#[tokio::test]
async fn a_typed_flow_job_carries_its_payload() {
    let boss = boss_with_queues("typed_flow_payload").await;
    let ids = order_flow(&boss).await;
    let charges = boss.queue::<Order>("charge").unwrap();
    let jobs = charges.fetch(FetchOptions::default()).await.unwrap();
    assert_eq!(jobs[0].id(), ids["charge"]);
    assert_eq!(jobs[0].data(), &Order { order: 7 });
}

#[tokio::test]
async fn a_dependent_reads_the_outputs_of_the_jobs_it_waited_for() {
    let boss = boss_with_queues("typed_flow_outputs").await;
    let ids = order_flow(&boss).await;
    for name in ["charge", "pack"] {
        boss.fetch(name, FetchOptions::default()).await.unwrap();
    }
    boss.complete(
        "charge",
        ids["charge"],
        json!({"receipt": "r-1"}),
    )
    .await
    .unwrap();
    boss.complete("pack", ids["pack"], json!({"boxes": 2}))
        .await
        .unwrap();
    boss.resolve_flow().await.unwrap();
    let ship = boss
        .fetch("ship", FetchOptions::default())
        .await
        .unwrap()
        .remove(0);
    let outputs = boss
        .dependency_outputs("ship", ship.id(), Page::default())
        .await
        .unwrap();
    assert_eq!(outputs.len(), 2);
    assert_eq!(outputs[0].name().as_str(), "charge");
    assert_eq!(outputs[0].id(), ids["charge"]);
    assert_eq!(
        outputs[0].output_as::<Charged>().unwrap(),
        Charged {
            receipt: "r-1".into()
        }
    );
    assert_eq!(
        outputs[1].output_as::<Packed>().unwrap(),
        Packed { boxes: 2 }
    );
    assert!(matches!(
        outputs[1].output_as::<Charged>(),
        Err(Error::Payload(_))
    ));
}

#[tokio::test]
async fn dependency_outputs_page_after_a_dependency() {
    let boss = boss_with_queues("typed_flow_paging").await;
    let ids = order_flow(&boss).await;
    let first = boss
        .dependency_outputs(
            "ship",
            ids["ship"],
            Page::default().limit(1),
        )
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].output(), None);
    let rest = boss
        .dependency_outputs(
            "ship",
            ids["ship"],
            Page::default().after(first[0].dependency().clone()),
        )
        .await
        .unwrap();
    assert_eq!(rest.len(), 1);
    assert_eq!(rest[0].id(), ids["pack"]);
}

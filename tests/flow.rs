mod common;

use pg_boss::{DependencyRef, FetchOptions, FlowJob, Page, PgBoss, QueueOptions};
use serde_json::json;

async fn boss_with_queues(schema: &str) -> PgBoss {
    let boss = common::fresh_boss(schema).await;
    for name in ["extract", "render"] {
        boss.create_queue(
            name,
            QueueOptions::builder().build().unwrap(),
        )
        .await
        .unwrap();
    }
    boss
}

fn diamond() -> Vec<FlowJob> {
    vec![
        FlowJob::new("a", "extract").data(json!({"part": 1})),
        FlowJob::new("b", "extract").data(json!({"part": 2})),
        FlowJob::new("out", "render").depends_on(["a", "b"]),
    ]
}

#[tokio::test]
async fn children_wait_until_every_parent_completes() {
    let boss = boss_with_queues("flow_wait").await;
    let ids = boss.flow(diamond()).await.unwrap();

    assert!(
        boss.fetch("render", FetchOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    let parents = boss
        .fetch(
            "extract",
            FetchOptions::builder().batch_size(2).build().unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(parents.len(), 2);

    boss.complete("extract", &[ids["a"]], None).await.unwrap();
    boss.resolve_flow().await.unwrap();
    assert!(
        boss.fetch("render", FetchOptions::default())
            .await
            .unwrap()
            .is_empty()
    );

    boss.complete("extract", &[ids["b"]], None).await.unwrap();
    assert_eq!(boss.resolve_flow().await.unwrap(), 1);
    let child = boss.fetch("render", FetchOptions::default()).await.unwrap();
    assert_eq!(child[0].id(), ids["out"]);
}

#[tokio::test]
async fn lists_dependencies_both_ways() {
    let boss = boss_with_queues("flow_refs").await;
    let ids = boss.flow(diamond()).await.unwrap();

    let parents = boss
        .dependencies("render", ids["out"], Page::default())
        .await
        .unwrap();
    let mut expected = vec![ids["a"], ids["b"]];
    expected.sort();
    assert_eq!(
        parents.iter().map(|parent| parent.id).collect::<Vec<_>>(),
        expected
    );

    let page: Vec<DependencyRef> = boss
        .dependencies(
            "render",
            ids["out"],
            Page::default().after(parents[0].clone()).limit(10),
        )
        .await
        .unwrap();
    assert_eq!(page, parents[1..].to_vec());

    let children = boss
        .dependents("extract", ids["a"], Page::default())
        .await
        .unwrap();
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].id, ids["out"]);
    assert_eq!(children[0].name.as_str(), "render");
}

#[tokio::test]
async fn rejects_an_invalid_flow_before_writing() {
    let boss = boss_with_queues("flow_invalid").await;
    let cycle = vec![
        FlowJob::new("a", "extract").depends_on(["b"]),
        FlowJob::new("b", "extract").depends_on(["a"]),
    ];
    assert!(matches!(
        boss.flow(cycle).await,
        Err(pg_boss::Error::InvalidFlow(_))
    ));
    assert!(
        boss.fetch("extract", FetchOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn a_flow_into_a_missing_queue_writes_nothing() {
    let boss = boss_with_queues("flow_missing").await;
    let jobs = vec![
        FlowJob::new("a", "extract"),
        FlowJob::new("b", "nowhere").depends_on(["a"]),
    ];
    assert!(matches!(
        boss.flow(jobs).await,
        Err(pg_boss::Error::QueueNotFound(_))
    ));
    assert!(
        boss.fetch("extract", FetchOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn the_background_resolver_releases_children() {
    let boss = common::fresh_boss_with("flow_background", |builder| {
        builder
            .supervise(true)
            .flow_interval(std::time::Duration::from_secs(1))
    })
    .await;
    for name in ["extract", "render"] {
        boss.create_queue(
            name,
            QueueOptions::builder().build().unwrap(),
        )
        .await
        .unwrap();
    }
    let ids = boss
        .flow(vec![
            FlowJob::new("a", "extract"),
            FlowJob::new("b", "render").depends_on(["a"]),
        ])
        .await
        .unwrap();
    boss.fetch("extract", FetchOptions::default())
        .await
        .unwrap();
    boss.complete("extract", &[ids["a"]], None).await.unwrap();
    common::eventually(
        std::time::Duration::from_secs(5),
        || async {
            !boss
                .fetch("render", FetchOptions::default())
                .await
                .unwrap()
                .is_empty()
        },
    )
    .await;
}

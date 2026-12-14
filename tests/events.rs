mod common;

use std::time::Duration;

use pg_boss::{Event, FlowJob, QueueOptions, SendOptions, WorkOptions, WorkerState};
use serde_json::Value;
use tokio::sync::broadcast::Receiver;

async fn next_matching(events: &mut Receiver<Event>, wanted: impl Fn(&Event) -> bool) -> Event {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match events.recv().await {
                Ok(event) if wanted(&event) => return event,
                Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(error) => panic!("event stream ended: {error}"),
            }
        }
    })
    .await
    .expect("event did not arrive")
}

#[tokio::test]
async fn reports_work_in_progress_and_the_stop() {
    let boss = common::fresh_boss("events_wip").await;
    boss.create_queue(
        "q",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    let mut events = boss.events();
    let id = boss
        .work("q", WorkOptions::default(), |_| async {
            tokio::time::sleep(Duration::from_millis(800)).await;
            Ok(Value::Null)
        })
        .await
        .unwrap();
    boss.send("q", None, SendOptions::default()).await.unwrap();

    let Event::Wip(wip) = next_matching(&mut events, |event| {
        matches!(event, Event::Wip(_))
    })
    .await
    else {
        unreachable!()
    };
    let busy = wip.iter().find(|entry| entry.count > 0).unwrap();
    assert_eq!(
        (
            busy.work_id,
            busy.name.as_str(),
            busy.state
        ),
        (id, "q", WorkerState::Active)
    );
    assert!(busy.last_job_started_on.is_some());

    common::eventually(Duration::from_secs(5), || async {
        boss.get_wip_data()
            .iter()
            .all(|entry| entry.count == 0 && entry.last_job_duration.is_some())
    })
    .await;

    boss.stop().await.unwrap();
    next_matching(&mut events, |event| {
        *event == Event::Stopped
    })
    .await;
    assert!(boss.get_wip_data().is_empty());
}

#[tokio::test]
async fn reports_flow_resolution() {
    let boss = common::fresh_boss("events_flow").await;
    for name in ["a", "b"] {
        boss.create_queue(
            name,
            QueueOptions::builder().build().unwrap(),
        )
        .await
        .unwrap();
    }
    let mut events = boss.events();
    let ids = boss
        .flow(vec![
            FlowJob::new("first", "a"),
            FlowJob::new("second", "b").depends_on(["first"]),
        ])
        .await
        .unwrap();
    boss.fetch("a", Default::default()).await.unwrap();
    boss.complete("a", &[ids["first"]], None).await.unwrap();
    boss.resolve_flow().await.unwrap();
    let event = next_matching(&mut events, |event| {
        matches!(event, Event::Flow { .. })
    })
    .await;
    assert!(matches!(
        event,
        Event::Flow { resolved: 1, .. }
    ));
}

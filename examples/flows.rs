//! Jobs with dependencies: `ship` waits for both `charge` and `pack` to complete.
//!
//! ```bash
//! docker compose up -d
//! cargo run --example flows
//! ```

use std::time::Duration;

use pg_boss::{DrainOptions, FlowJob, HandlerError, PgBoss, QueueOptions, WorkOptions};
use serde_json::{Value, json};

const DATABASE_URL: &str = "postgres://postgres:postgres@127.0.0.1:54329/pgboss";
const QUEUES: [&str; 3] = ["charge", "pack", "ship"];

#[tokio::main]
async fn main() -> Result<(), pg_boss::Error> {
    let url = std::env::var("DATABASE_URL").unwrap_or_else(|_| DATABASE_URL.to_string());
    let boss = PgBoss::builder().connection_string(url).build()?;
    boss.start().await?;
    for queue in QUEUES {
        boss.create_queue(queue, QueueOptions::default()).await?;
        boss.work(
            queue,
            WorkOptions::default(),
            move |jobs| async move {
                println!("{queue}: {}", jobs[0].data());
                Ok::<Value, HandlerError>(Value::Null)
            },
        )
        .await?;
    }

    let ids = boss
        .flow(vec![
            FlowJob::new("charge", "charge").data(json!({"order": 7})),
            FlowJob::new("pack", "pack").data(json!({"order": 7})),
            FlowJob::new("ship", "ship")
                .data(json!({"order": 7}))
                .depends_on(["charge", "pack"]),
        ])
        .await?;
    println!("flow sent: {ids:?}");

    boss.drain_with(DrainOptions::default().timeout(Duration::from_secs(30)))
        .await?;
    boss.stop().await
}

//! Send a job and work it.
//!
//! ```bash
//! docker compose up -d
//! cargo run --example basic
//! ```

use std::time::Duration;

use pg_boss::{HandlerError, PgBoss, QueueOptions, SendOptions, WorkOptions};
use serde_json::{Value, json};

const DATABASE_URL: &str = "postgres://postgres:postgres@127.0.0.1:54329/pgboss";

#[tokio::main]
async fn main() -> Result<(), pg_boss::Error> {
    let url = std::env::var("DATABASE_URL").unwrap_or_else(|_| DATABASE_URL.to_string());
    let boss = PgBoss::builder().connection_string(url).build()?;
    boss.start().await?;

    boss.create_queue("greetings", QueueOptions::default())
        .await?;
    let id = boss
        .send(
            "greetings",
            json!({"name": "Ana"}),
            SendOptions::default(),
        )
        .await?;
    println!("sent {id:?}");

    boss.work(
        "greetings",
        WorkOptions::default(),
        |jobs| async move {
            for job in &jobs {
                println!("hello, {}", job.data()["name"]);
            }
            Ok::<Value, HandlerError>(Value::Null)
        },
    )
    .await?;

    boss.drain(
        Some("greetings"),
        Some(Duration::from_secs(10)),
    )
    .await?;
    boss.stop().await
}

//! A schedule: a job every minute, in a time zone.
//!
//! ```bash
//! docker compose up -d
//! cargo run --example cron
//! ```

use pg_boss::{HandlerError, PgBoss, QueueOptions, ScheduleOptions, WorkOptions};
use serde_json::{Value, json};

const DATABASE_URL: &str = "postgres://postgres:postgres@127.0.0.1:54329/pgboss";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("DATABASE_URL").unwrap_or_else(|_| DATABASE_URL.to_string());
    let boss = PgBoss::builder().connection_string(url).build()?;
    boss.start().await?;
    boss.create_queue("reports", QueueOptions::default())
        .await?;

    let options = ScheduleOptions::builder()
        .timezone("Europe/Madrid".parse()?)
        .build()?;
    boss.schedule_with(
        "reports",
        "* * * * *",
        json!({"kind": "minutely"}),
        options,
    )
    .await?;

    boss.work(
        "reports",
        WorkOptions::default(),
        |jobs| async move {
            println!("report: {}", jobs[0].data());
            Ok::<Value, HandlerError>(Value::Null)
        },
    )
    .await?;

    println!("waiting for the next minute; press Ctrl-C to stop");
    tokio::signal::ctrl_c().await?;
    boss.unschedule("reports", "").await?;
    boss.stop().await?;
    Ok(())
}

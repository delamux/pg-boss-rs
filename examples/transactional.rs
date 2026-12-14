//! A handler whose database writes commit together with the job's completion.
//!
//! ```bash
//! docker compose up -d
//! cargo run --example transactional
//! ```

use std::time::Duration;

use pg_boss::{PgBoss, QueueOptions, SendOptions, WorkOptions};
use serde_json::json;

const DATABASE_URL: &str = "postgres://postgres:postgres@127.0.0.1:54329/pgboss";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("DATABASE_URL").unwrap_or_else(|_| DATABASE_URL.to_string());
    let boss = PgBoss::builder().connection_string(url).build()?;
    boss.start().await?;
    sqlx::query("CREATE TABLE IF NOT EXISTS payments (order_id int PRIMARY KEY)")
        .execute(boss.pool())
        .await?;
    boss.create_queue("payments", QueueOptions::default())
        .await?;
    boss.send(
        "payments",
        json!({"order": 1}),
        SendOptions::default(),
    )
    .await?;

    boss.work_transactional(
        "payments",
        WorkOptions::default(),
        |jobs, mut tx| async move {
            let order = jobs[0].data()["order"].as_i64().unwrap_or_default();
            sqlx::query("INSERT INTO payments VALUES ($1) ON CONFLICT DO NOTHING")
                .bind(order)
                .execute(&mut *tx)
                .await?;
            // Returning the transaction commits the insert and the completion together;
            // an error rolls both back and fails the job.
            Ok((tx, json!({"paid": order})))
        },
    )
    .await?;

    boss.drain(
        Some("payments"),
        Some(Duration::from_secs(10)),
    )
    .await?;
    boss.stop().await?;
    Ok(())
}

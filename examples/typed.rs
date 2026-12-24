//! Typed payloads with serde, and middleware around the handler.
//!
//! ```bash
//! docker compose up -d
//! cargo run --example typed
//! ```

use std::time::Duration;

use pg_boss::{
    DrainOptions, HandlerError, PgBoss, QueueOptions, TypedJob, WorkOptions,
    middleware::{Stack, Tracing, from_fn},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

const DATABASE_URL: &str = "postgres://postgres:postgres@127.0.0.1:54329/pgboss";

#[derive(Debug, Serialize, Deserialize)]
struct Invoice {
    customer: String,
    cents: u64,
}

#[derive(Debug, Serialize)]
struct Charged {
    receipt: String,
}

#[tokio::main]
async fn main() -> Result<(), pg_boss::Error> {
    let url = std::env::var("DATABASE_URL").unwrap_or_else(|_| DATABASE_URL.to_string());
    let boss = PgBoss::builder().connection_string(url).build()?;
    boss.start().await?;
    boss.create_queue("invoices", QueueOptions::default())
        .await?;
    boss.create_queue("audit", QueueOptions::default()).await?;

    let invoice = Invoice {
        customer: "acme".into(),
        cents: 4_200,
    };
    boss.send_typed("invoices", &invoice).await?;

    // Typed handler: payloads arrive as `Invoice`, the output is serialized from `Charged`.
    boss.queue::<Invoice>("invoices")?
        .work(
            WorkOptions::default(),
            |jobs: Vec<TypedJob<Invoice>>| async move {
                let invoice = jobs[0].data();
                println!(
                    "charging {} cents to {}",
                    invoice.cents, invoice.customer
                );
                Ok::<_, HandlerError>(Charged {
                    receipt: format!("r-{}", jobs[0].id()),
                })
            },
        )
        .await?;

    // Middleware: logging plus a guard that runs before every batch.
    let handler = Stack::new()
        .layer(Tracing)
        .layer(from_fn(|jobs, next| async move {
            println!("audit batch of {}", jobs.len());
            next.run(jobs).await
        }))
        .handler(|_jobs| async { Ok::<Value, HandlerError>(Value::Null) });
    boss.work("audit", WorkOptions::default(), handler).await?;
    boss.send("audit", None).await?;

    boss.drain_with(DrainOptions::default().timeout(Duration::from_secs(10)))
        .await?;
    boss.stop().await
}

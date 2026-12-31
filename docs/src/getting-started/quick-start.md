# Quick start

```rust,no_run
use std::time::Duration;

use pg_boss::{DrainOptions, HandlerError, PgBoss, QueueOptions, WorkOptions};
use serde_json::{Value, json};

#[tokio::main]
async fn main() -> Result<(), pg_boss::Error> {
    // 1. Build and start the client: it installs or migrates the schema.
    let boss = PgBoss::builder()
        .connection_string("postgres://postgres:postgres@127.0.0.1:54329/pgboss")
        .build()?;
    boss.start().await?;

    // 2. Queues are created explicitly.
    boss.create_queue("greetings", QueueOptions::default()).await?;

    // 3. Send a job. The payload is any JSON value.
    let id = boss
        .send("greetings", json!({ "name": "Ana" }))
        .await?;
    println!("sent {id:?}");

    // 4. Work the queue. Ok completes the batch, Err fails it (and it retries).
    boss.work("greetings", WorkOptions::default(), |jobs| async move {
        for job in &jobs {
            println!("hello, {}", job.data()["name"]);
        }
        Ok::<Value, HandlerError>(Value::Null)
    })
    .await?;

    // 5. Wait until the queue is empty, then stop gracefully.
    boss.drain_with(DrainOptions::queue("greetings")?.timeout(Duration::from_secs(10))).await?;
    boss.stop().await
}
```

Run the examples in the repository against the local database:

```bash
cargo run --example basic          # send and work
cargo run --example typed          # serde payloads and middleware
cargo run --example flows          # jobs with dependencies
cargo run --example cron           # a schedule every minute
cargo run --example shutdown       # graceful stop on Ctrl-C / SIGTERM
cargo run --example transactional  # handler writes and completion in one transaction
```

//! The operations of `benches/node/bench.mjs`, one for one, so the two can be compared: the same
//! iteration counts, warm-up, prefill and timed spans, and so the same number of jobs in the table
//! when each operation runs. `queue.rs` measures with criterion, which repeats an operation for a
//! fixed time and leaves a far larger table behind, so its numbers are for tracking pg-boss-rs
//! against itself, not for comparing with Node.js.
//!
//! ```bash
//! docker compose up -d
//! cargo bench --bench compare
//! ```
//!
//! Set `PGBOSS_TEST_URL` to use another database. Each run recreates the `bench_rust` schema.

use std::{
    future::Future,
    time::{Duration, Instant},
};

use pg_boss::{
    DrainOptions, FetchOptions, HandlerError, PgBoss, QueueOptions, SendOptions, WorkOptions,
};
use serde_json::{Value, json};

const SCHEMA: &str = "bench_rust";
const QUEUE: &str = "bench";
const BATCH: usize = 100;
const WORK_JOBS: usize = 1_000;
const DEFAULT_URL: &str = "postgres://postgres:postgres@127.0.0.1:54329/pgboss";

fn payloads(count: usize) -> Vec<(Option<Value>, SendOptions)> {
    (0..count)
        .map(|n| {
            (
                Some(json!({"n": n})),
                SendOptions::default(),
            )
        })
        .collect()
}

// A warm-up pass, then the timed ones, as bench.mjs measures.
async fn measure<F, Fut>(label: &str, iterations: u32, elements: usize, mut run: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = ()>,
{
    run().await;
    let started = Instant::now();
    for _ in 0..iterations {
        run().await;
    }
    let per_operation = started.elapsed().as_secs_f64() / f64::from(iterations);
    println!(
        "{label:<22} {:>10.3} ms  {:>8.0} elem/s",
        per_operation * 1000.0,
        elements as f64 / per_operation
    );
}

#[tokio::main]
async fn main() {
    let url = std::env::var("PGBOSS_TEST_URL").unwrap_or_else(|_| DEFAULT_URL.to_string());
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(20)
        .connect(&url)
        .await
        .expect("bench database must be running: docker compose up -d");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP SCHEMA IF EXISTS {SCHEMA} CASCADE"
    )))
    .execute(&pool)
    .await
    .expect("dropping the bench schema");
    let boss = PgBoss::builder()
        .pool(pool)
        .schema(SCHEMA)
        .supervise(false)
        .schedule(false)
        .build()
        .expect("bench client");
    boss.start().await.expect("installing the bench schema");
    boss.create_queue(QUEUE, QueueOptions::default())
        .await
        .expect("bench queue");
    measure("queue/send", 300, 1, || async {
        boss.send(QUEUE, json!({"n": 1})).await.expect("send");
    })
    .await;
    measure(
        "queue/insert_100",
        100,
        BATCH,
        || async {
            boss.insert(QUEUE, payloads(BATCH)).await.expect("insert");
        },
    )
    .await;
    boss.insert(QUEUE, payloads(400)).await.expect("prefill");
    measure(
        "queue/fetch_and_complete",
        300,
        1,
        || async {
            let jobs = boss
                .fetch(QUEUE, FetchOptions::default())
                .await
                .expect("fetch");
            boss.complete(QUEUE, &jobs, None).await.expect("complete");
        },
    )
    .await;
    measure(
        "worker/work_1000_jobs",
        5,
        WORK_JOBS,
        || async {
            boss.delete_all_jobs(QUEUE).await.expect("clear queue");
            boss.insert(QUEUE, payloads(WORK_JOBS))
                .await
                .expect("insert");
            let options = WorkOptions::builder()
                .batch_size(50)
                .local_concurrency(4)
                .polling_interval(Duration::from_millis(500))
                .build()
                .expect("work options");
            let worker = boss
                .work(QUEUE, options, |_| async {
                    Ok::<Value, HandlerError>(Value::Null)
                })
                .await
                .expect("work");
            boss.drain_with(
                DrainOptions::queue(QUEUE)
                    .expect("queue name")
                    .timeout(Duration::from_secs(120)),
            )
            .await
            .expect("drain");
            boss.off_work_by_id(worker).await;
        },
    )
    .await;
    boss.stop().await.expect("stop");
}

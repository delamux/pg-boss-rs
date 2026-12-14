//! Throughput and latency of the hot paths, against a real Postgres.
//!
//! ```bash
//! docker compose up -d
//! cargo bench --bench queue
//! ```
//!
//! Set `PGBOSS_TEST_URL` to use another database. Each run recreates the `bench` schema.

use std::time::{Duration, Instant};

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use pg_boss::{FetchOptions, HandlerError, PgBoss, QueueOptions, SendOptions, WorkOptions};
use serde_json::{Value, json};
use tokio::runtime::Runtime;

const SCHEMA: &str = "bench";
const QUEUE: &str = "bench";
const BATCH: usize = 100;
const DEFAULT_URL: &str = "postgres://postgres:postgres@127.0.0.1:54329/pgboss";

fn database_url() -> String {
    std::env::var("PGBOSS_TEST_URL").unwrap_or_else(|_| DEFAULT_URL.to_string())
}

async fn boss() -> PgBoss {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(20)
        .connect(&database_url())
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
    boss
}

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

fn bench(c: &mut Criterion) {
    let runtime = Runtime::new().expect("tokio runtime");
    let boss = runtime.block_on(boss());

    let mut group = c.benchmark_group("queue");
    group
        .sample_size(30)
        .measurement_time(Duration::from_secs(10));

    group.throughput(Throughput::Elements(1));
    group.bench_function("send", |b| {
        b.to_async(&runtime).iter(|| async {
            boss.send(
                QUEUE,
                json!({"n": 1}),
                SendOptions::default(),
            )
            .await
            .expect("send")
        })
    });

    group.throughput(Throughput::Elements(BATCH as u64));
    group.bench_function("insert_100", |b| {
        b.to_async(&runtime)
            .iter(|| async { boss.insert(QUEUE, payloads(BATCH)).await.expect("insert") })
    });

    group.throughput(Throughput::Elements(1));
    group.bench_function("fetch_and_complete", |b| {
        b.to_async(&runtime).iter_custom(|iterations| {
            let boss = boss.clone();
            async move {
                boss.insert(QUEUE, payloads(iterations as usize))
                    .await
                    .expect("insert");
                let started = Instant::now();
                for _ in 0..iterations {
                    let jobs = boss
                        .fetch(QUEUE, FetchOptions::default())
                        .await
                        .expect("fetch");
                    boss.complete(QUEUE, &jobs, None).await.expect("complete");
                }
                started.elapsed()
            }
        })
    });
    group.finish();

    let mut group = c.benchmark_group("worker");
    group
        .sample_size(10)
        .measurement_time(Duration::from_secs(20));
    const JOBS: usize = 1_000;
    group.throughput(Throughput::Elements(JOBS as u64));
    group.bench_function("work_1000_jobs", |b| {
        b.to_async(&runtime).iter_custom(|iterations| {
            let boss = boss.clone();
            async move {
                let mut total = Duration::ZERO;
                for _ in 0..iterations {
                    boss.delete_all_jobs(QUEUE).await.expect("clear queue");
                    boss.insert(QUEUE, payloads(JOBS)).await.expect("insert");
                    let options = WorkOptions::builder()
                        .batch_size(50)
                        .local_concurrency(4)
                        .polling_interval(Duration::from_millis(500))
                        .build()
                        .expect("work options");
                    let started = Instant::now();
                    let worker = boss
                        .work(QUEUE, options, |_| async {
                            Ok::<Value, HandlerError>(Value::Null)
                        })
                        .await
                        .expect("work");
                    boss.drain(
                        Some(QUEUE),
                        Some(Duration::from_secs(120)),
                    )
                    .await
                    .expect("drain");
                    total += started.elapsed();
                    boss.off_work_by_id(worker).await;
                }
                total
            }
        })
    });
    group.finish();

    runtime.block_on(boss.stop()).expect("stop");
}

criterion_group!(benches, bench);
criterion_main!(benches);

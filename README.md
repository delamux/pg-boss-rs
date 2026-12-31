# pg-boss-rs

A PostgreSQL job queue for Rust, **inspired by [pg-boss](https://github.com/timgit/pg-boss)**, the job queue for Node.js by Tim Jones.

This is an independent project, not affiliated with or endorsed by pg-boss. It covers everything pg-boss does and is database-compatible with **pg-boss 12.42.0 (schema version 49)**, so Rust and Node.js workers can share the same queues; a test runs both libraries on one database to keep it that way. From there it goes further, with what a Rust library can offer: typed queues checked by the compiler, permanent errors, middleware, attempt fencing. The API is idiomatic Rust rather than a line-by-line copy: options are typed, nullable values are `Option`s, and domain rules live in pure, separately tested modules.

```toml
[dependencies]
pg-boss-rs = "0.6"
```

The package is `pg-boss-rs`; the library is imported as `pg_boss`. See [ROADMAP.md](ROADMAP.md) for what is planned.

**Documentation:** https://delamux.github.io/pg-boss-rs/

## Features

- **Jobs**: send (delayed, throttled, debounced, singleton, grouped), insert, fetch, complete, fail, cancel, retry, resume, delete, update, upsert, restore, find.
- **Queues**: every policy (standard, short, singleton, stately, exclusive, key strict FIFO), partitions, dead letters, pause/resume, retry backoff, redrive and redrive preview.
- **Workers**: polling with LISTEN/NOTIFY wake-ups, batches, local concurrency, priority filters, group concurrency (database tiers and local limits), a per-worker rate limit, heartbeats, per-job results, transactional handlers, `drain`, and `stop_with` with a grace deadline.
- **Flows**: jobs with dependencies, resolved in the background or on demand.
- **Schedules**: cron and RRULE recurrences, time zones, minute or second precision, previews.
- **Pub/sub**: subscribe and publish across queues.
- **Maintenance**: expiration, retention, queue stats, instances registry, warnings (backlog, paused queue, slow query, clock skew, invalid schedule, handler overrun, vacuum health, index bloat), schema drift detection and reindexing.
- **Migrations**: from schema 25 up to 49, including the deferred concurrent index builds (BAM), and rollback from 49 down to 25.
- **Observability**: an event stream (`events()`), work-in-progress data, status flags, test spies, and optional OpenTelemetry traces and metrics.
- **Rust API**: typed queues that bind a queue to its payload type (`boss.queue::<Email>("emails")`) and typed payloads with serde (`send_typed`), middleware around handlers, permanent errors that skip the remaining retries (`Permanent::new(error)`), unavailable-service errors that wait for a service without spending retries (`Unavailable::new(error).retry_after(delay)`, not in pg-boss), a per-worker circuit breaker that stops fetching while a service is down (`WorkOptions::circuit_breaker`, not in pg-boss), job leases that fail a fetched job at once when it is dropped unsettled (`boss.lease`), synchronous handlers for CPU-bound jobs on the blocking pool (`work_blocking`), typed flows, per-job cancellation signals, and attempt-fenced commands.
- **CLI**: `pg-boss` binary with `version`, `doctor`, `create`, `migrate`, `rollback`, `plans` and `reindex`.

Conformance is checked by behaviour against upstream: fresh installs, every migration and every rollback step are compared with what pg-boss itself produces in the same database.

## Quick start

```rust,no_run
use pg_boss::{HandlerError, PgBoss, QueueOptions, SendOptions, WorkOptions};
use serde_json::{Value, json};

#[tokio::main]
async fn main() -> Result<(), pg_boss::Error> {
    let boss = PgBoss::builder()
        .connection_string("postgres://postgres:postgres@localhost/app")
        .build()?;
    boss.start().await?;

    boss.create_queue("emails", QueueOptions::default()).await?;
    boss.send("emails", json!({"to": "ana@example.com"})).await?;

    boss.work("emails", WorkOptions::default(), |jobs| async move {
        println!("sending to {}", jobs[0].data()["to"]);
        Ok::<Value, HandlerError>(Value::Null)
    })
    .await?;
    Ok(())
}
```

More in [`examples/`](examples): `basic`, `typed` (serde and middleware), `flows`, `cron`, `shutdown` (signals and grace period) and `transactional`. Run them with `cargo run --example <name>` after `docker compose up -d`.

## Cargo features

| Feature | What it adds |
|---|---|
| `opentelemetry` | Producer, receive, process and settle spans, trace context propagation through the `trace_context` column, and the messaging metrics |
| `metrics` | The same messaging metrics through the [`metrics`](https://crates.io/crates/metrics) facade, for any exporter such as Prometheus, without OpenTelemetry |
| `codec-aes-gcm` | The `AesGcm` payload codec: typed queues store their payloads encrypted with AES-256-GCM |
| `codec-zstd` | The `Zstd` payload codec: typed queues store their payloads compressed with zstd |

## Development

```bash
docker compose up -d          # Postgres 18 on 127.0.0.1:54329 (postgres/postgres, database pgboss)
npm ci --prefix tests/node    # pg-boss 12.42.0 on Node, for the interoperability tests
cargo test
cargo test --all-features
```

Set `PGBOSS_TEST_URL` to use another database.

### Benchmarks

`cargo bench --bench compare` and `benches/node` (`npm install && npm run bench`) run the same queue operations one for one against the same database, through pg-boss-rs and through pg-boss 12.42.0 on Node.js. Median of three alternating rounds on one machine (12 cores, PostgreSQL 18 in Docker):

| Operation | pg-boss-rs | pg-boss (Node.js) |
|---|---|---|
| `send` | **1.27 ms** | 1.55 ms |
| `insert` of 100 jobs | **3.33 ms** (~30,000 jobs/s) | 3.64 ms (~27,500 jobs/s) |
| `fetch` + `complete` | **2.57 ms** | 2.95 ms |
| worker draining 1,000 jobs | **66 ms** (~15,100 jobs/s) | 69 ms (~14,600 jobs/s) |

PostgreSQL does most of the work on both sides, so the two are on par, with pg-boss-rs about 10–20 % ahead on single operations and a few percent on the worker. The schedule engine (`cargo bench --bench schedule`, `npm run bench:schedule`), pure CPU, computes the next occurrences of a cron or RRULE expression 2–170× faster than pg-boss. See the [benchmark results](https://delamux.github.io/pg-boss-rs/project/benchmarks.html) for ranges, method and how to read them.

## Versioning

See [CHANGELOG.md](CHANGELOG.md). Before 1.0 a minor version may break the API; every release states the pg-boss version and schema version it is compatible with. The minimum supported Rust version (MSRV) is 1.94, checked in CI. It follows sqlx's MSRV and rises only in a minor release, never in a patch, with a CHANGELOG entry saying so. 1.0 waits for sqlx 1.0: sqlx types are part of the public API (the pool, `JobTransaction`, `boss.on(&mut tx)`), so until sqlx is stable a sqlx upgrade can break ours.

## Differences from upstream

- Only PostgreSQL is supported. The adapters (Drizzle, Knex, Prisma, PGlite, Bun), the CockroachDB, YugabyteDB and Citus backends, the dashboard and the proxy packages are not ported.
- An injectable `Clock` (`PgBossBuilder::clock`) drives the client-side checks; job times still come from the database's `job_now()`.

## License

MIT. Inspired by pg-boss, Copyright (c) 2016 Tim Jones (MIT). Large parts of the SQL follow pg-boss's queries, adapted for Rust.

## Acknowledgements

All credit for the queue design, the schema and the SQL techniques goes to [pg-boss](https://github.com/timgit/pg-boss) and its contributors.

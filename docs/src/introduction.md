# pg-boss-rs

**pg-boss-rs** is a job queue for Rust that stores its jobs in PostgreSQL. It is inspired by
[pg-boss](https://github.com/timgit/pg-boss), the Node.js queue by Tim Jones, and it shares its
database schema with pg-boss 12.42 (schema version 49): a Rust service and a Node.js service can
send to and work the same queues.

> pg-boss-rs is an independent project. It is not affiliated with, nor endorsed by, the pg-boss
> authors. All credit for the original design goes to them.

## Why a queue in Postgres

- **One system to run.** If you already have PostgreSQL, you already have a durable,
  transactional queue. No broker to deploy, monitor and back up.
- **Exactly-once hand-off.** Jobs are claimed with `SELECT … FOR UPDATE SKIP LOCKED`: many
  workers on many machines can fetch from one queue, and no two get the same job.
- **Transactions.** A job can be sent in the same transaction as your business write, and a
  worker can complete a job in the same transaction as its side effects.

## What it does

| Area | Features |
|---|---|
| Jobs | send, insert, delayed, throttled, debounced, singleton, grouped, priorities, retries with backoff, expiration, retention |
| Queues | six policies (standard, short, singleton, stately, exclusive, key strict FIFO), partitions, dead letters, pause, stats |
| Workers | batches, local concurrency, LISTEN/NOTIFY wake-ups, per-job results, typed payloads, transactional handlers, middleware, group concurrency, rate limit, heartbeats, cancellation signals |
| Orchestration | flows (job dependencies), cron and RRULE schedules, pub/sub |
| Operations | maintenance, warnings, reindexing, schema drift detection, instance registry, events, spies, OpenTelemetry, `metrics` |
| Schema | migrations from schema 25 to 49 and back, deferred index builds, a `pg-boss` CLI |

## Where to go next

- New here: [Installation](getting-started/installation.md) and the
  [Quick start](getting-started/quick-start.md).
- Want the mental model first: [How it works](getting-started/how-it-works.md).
- Looking for an option: [Configuration reference](operations/configuration.md).
- The API reference lives on [docs.rs](https://docs.rs/pg-boss) once published; until then run
  `cargo doc --open`.

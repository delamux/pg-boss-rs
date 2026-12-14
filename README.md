# pg-boss-rs

A PostgreSQL job queue for Rust, **inspired by [pg-boss](https://github.com/timgit/pg-boss)**, the job queue for Node.js by Tim Jones.

This is an independent project, not affiliated with or endorsed by pg-boss. It follows pg-boss's design and is database-compatible with **pg-boss 12.42.0 (schema version 49)**, so Rust and Node.js workers can share the same queues. The API is idiomatic Rust rather than a line-by-line copy: options are typed, nullable values are `Option`s, and domain rules live in pure, separately tested modules.

> Work in progress. Not yet published on crates.io. See [ROADMAP.md](ROADMAP.md) for what is planned.

## Features

- **Jobs**: send (delayed, throttled, debounced, singleton, grouped), insert, fetch, complete, fail, cancel, retry, resume, delete, update, upsert, restore, find.
- **Queues**: every policy (standard, short, singleton, stately, exclusive, key strict FIFO), partitions, dead letters, pause/resume, retry backoff, redrive and redrive preview.
- **Workers**: polling with LISTEN/NOTIFY wake-ups, batches, local concurrency, priority filters, group concurrency (database tiers and local limits), heartbeats, per-job results, transactional handlers, `drain`, and `stop_with` with a grace deadline.
- **Flows**: jobs with dependencies, resolved in the background or on demand.
- **Schedules**: cron and RRULE recurrences, time zones, minute or second precision, previews.
- **Pub/sub**: subscribe and publish across queues.
- **Maintenance**: expiration, retention, queue stats, instances registry, warnings (backlog, paused queue, slow query, clock skew, invalid schedule, handler overrun, vacuum health, index bloat), schema drift detection and reindexing.
- **Migrations**: from schema 25 up to 49, including the deferred concurrent index builds (BAM), and rollback from 49 down to 25.
- **Observability**: an event stream (`events()`), work-in-progress data, status flags, test spies, and optional OpenTelemetry traces and metrics.
- **CLI**: `pg-boss` binary with `version`, `doctor`, `create`, `migrate`, `rollback`, `plans` and `reindex`.

Conformance is checked by behaviour against upstream: fresh installs, every migration and every rollback step are compared with what pg-boss itself produces in the same database.

## Cargo features

| Feature | What it adds |
|---|---|
| `opentelemetry` | Producer, receive, process and settle spans, trace context propagation through the `trace_context` column, and the messaging metrics |

## Development

```bash
docker compose up -d   # Postgres 18 on 127.0.0.1:54329 (postgres/postgres, database pgboss)
cargo test
cargo test --all-features
```

Set `PGBOSS_TEST_URL` to use another database.

## Differences from upstream

- Only PostgreSQL is supported. The adapters (Drizzle, Knex, Prisma, PGlite, Bun), the CockroachDB, YugabyteDB and Citus backends, the dashboard and the proxy packages are not ported.
- There is no injectable test clock. Time comes from the database's `job_now()`.
- Schema names must be lower-case bare identifiers.

## License

MIT. Inspired by pg-boss, Copyright (c) 2016 Tim Jones (MIT). Large parts of the SQL follow pg-boss's queries, adapted for Rust.

## Acknowledgements

All credit for the queue design, the schema and the SQL techniques goes to [pg-boss](https://github.com/timgit/pg-boss) and its contributors.

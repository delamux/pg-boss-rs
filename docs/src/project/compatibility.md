# Compatibility with pg-boss

pg-boss-rs targets **pg-boss 12.42.0, schema version 49**.

## Sharing a database with Node.js

Both libraries read and write the same tables with the same semantics, so you can mix them:

- send from Node.js and work in Rust, or the other way round;
- run maintenance and cron from either side: claims and advisory locks are shared;
- migrate from either side: a Rust client migrates a schema created by pg-boss 9 or later, and
  pg-boss accepts a schema migrated by Rust.

Conformance is checked by behaviour, not by byte-for-byte SQL: fresh installs, every migration
and every rollback are compared with what pg-boss itself produces in the same database, and the
job lifecycle is covered by integration tests against PostgreSQL. A separate test runs pg-boss
12.42.0 on Node.js beside pg-boss-rs on one database (`tests/node_interop.rs`, run in CI): jobs,
retries and dead letters crossing both ways, schedules created on one side and run by the other,
and a schema Node migrated being worked by Rust.

## Naming

The API follows the [Rust API Guidelines](https://rust-lang.github.io/api-guidelines/) rather
than pg-boss's names: getters without a `get_` prefix (`queues`, `queue_stats`, `find_job`), a
short call and a `_with` variant that takes options (`send` / `send_with`), builders for options,
named types instead of bare `Option` or `bool` arguments, `Duration` for intervals, and enums
where pg-boss uses strings (`QueuePolicy`, `JobState`, `Backoff`). The database is the same; only
the Rust names differ.

## What is different

- Only PostgreSQL is supported. The ORM adapters (Drizzle, Knex, Prisma, PGlite, Bun), the
  CockroachDB, YugabyteDB and Citus backends, the dashboard and the proxy packages are not
  ported.
- Rust-only additions: typed queues and payloads, permanent errors, middleware, per-job
  cancellation signals, attempt-fenced commands, a per-worker rate limit and the `metrics`
  feature.
- `Unavailable` errors, which pg-boss does not have: a Rust worker puts the jobs back to wait for
  a service without spending a retry, still bounded by their retention. Node workers fetch those
  jobs without counting an attempt, but spend a retry on every error they get themselves (see
  [Unavailable services](../guide/workers.md#unavailable-services)).
- A per-worker circuit breaker, which pg-boss does not have: after so many `Unavailable` batches
  in a row a worker stops fetching and probes the service now and then (see
  [Circuit breaker](../guide/concurrency.md#circuit-breaker)).
- Caller-supplied connections (pg-boss's `db` option) are `boss.on(&mut tx)`, a scoped handle.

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
job lifecycle is covered by integration tests against PostgreSQL.

## Naming

The API follows Rust conventions: `snake_case` methods (`send_after`, `get_queue_stats`),
builders for options, `Option` for anything nullable, `Duration` for intervals, and enums where
pg-boss uses strings (`QueuePolicy`, `JobState`, `Backoff`).

## What is different

- Only PostgreSQL is supported. The ORM adapters (Drizzle, Knex, Prisma, PGlite, Bun), the
  CockroachDB, YugabyteDB and Citus backends, the dashboard and the proxy packages are not
  ported.
- Schema names must be lower-case bare identifiers.
- Rust-only additions: typed payloads, middleware, per-job cancellation signals, a per-worker
  rate limit and the `metrics` feature.
- Caller-supplied connections (pg-boss's `db` option) are `boss.on(&mut tx)`, a scoped handle.

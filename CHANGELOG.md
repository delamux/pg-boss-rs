# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project follows
[Semantic Versioning](https://semver.org/spec/v2.0.0.html): before 1.0, a minor version may break
the API, and a patch version never does.

The database schema follows pg-boss: each release states the pg-boss version and schema version
it is compatible with.

## [Unreleased]

## [0.1.0] - 2026-12-14

Compatible with pg-boss 12.42.0, schema version 49.

### Changed

- `delete_all_jobs` returns `Option<u64>`: `None` when a partitioned queue was truncated.
- `LatencyPercentile::p` is an `f64`, so fractional percentiles such as 99.9 are accepted.

### Added

- Job queue on PostgreSQL inspired by pg-boss: jobs, queue policies, workers, flows, cron and
  RRULE schedules, pub/sub, maintenance, migrations 25→49 with rollbacks, events, spies,
  graceful stop, the `pg-boss` CLI and optional OpenTelemetry.
- Attempt fencing: `JobAttempt`, `JobRefs`, and `complete`, `fail`, `cancel`, `delete_job` and
  `touch` taking ids, jobs or attempts. `CommandResponse::settled` reports the ids that landed.
- Per-job cancellation: `Job::signal()` and `CancelReason`, tripped by timeouts, by a stop past
  its grace period and by a lost claim.
- `complete_with` and `CompleteOptions::include_queued`.
- Settles retried when the connection drops.
- Typed API: `send_typed`, `work_typed`, `TypedJob` and `Job::data_as`.
- Middleware around handlers: `middleware::Stack`, `Middleware`, `from_fn` and `Tracing`.
- Examples: basic, typed, flows, cron, shutdown and transactional.
- `metrics` feature: the messaging metrics through the `metrics` facade.
- Criterion benchmarks: `cargo bench --bench queue`.
- Group concurrency re-checked after fetch, with window and hop fetch for large backlogs;
  `work_detailed`, `burst_when_ready_exceeds`, `off_work_with`, `notify_worker_by_id` and
  `get_queues_by_name`.
- Scheduler: the 12.40 cron statement with send-it bridge rows for older Node instances,
  `singleton_next_slot`, second-precision ticks only on the claim holder, claim timers, and an
  injectable `Clock`.
- Lifecycle: `start_with(StartOptions)` with retries, serialized start and stop, LISTEN backoff
  and heartbeat, `Event::Bam`, `Event::Warning` with data, NOTIFY from `update()` and an atomic
  `upsert()`.
- Maintenance: `supervise_with(SuperviseOptions)`, `delete_every_job`, dependency cleanup,
  `slow_query` warnings, queue deltas, job dependency fields and a fuller instance registry.
- `WorkOptions::rate_limit(RateLimit)`: at most so many jobs per period for one worker.
- A Node.js comparison benchmark in `benches/node`.
- Caller-supplied connections: `PgBoss::on(&mut tx)` returns a `Scoped` handle whose `send`,
  `insert`, `publish`, `fetch`, settles, edits, `flow`, `schedule` and reads join the caller's
  transaction (upstream `ConnectionOptions.db`).
- Throughput true-up: with `persist_queue_stats`, jobs that committed after the pass that counted
  their window are added back onto the recorded snapshots that missed them.
- The supervisor's next pass is measured from when its claims were stamped, not from when the
  pass ended.
- The instance registry records `startAttempt` for a client that started after retries.
- CI: fmt, clippy, tests on Postgres 18, MSRV 1.94, docs, cargo-deny and cargo-audit.

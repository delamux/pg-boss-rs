# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project follows
[Semantic Versioning](https://semver.org/spec/v2.0.0.html): before 1.0, a minor version may break
the API, and a patch version never does.

The database schema follows pg-boss: each release states the pg-boss version and schema version
it is compatible with.

## [Unreleased]

Compatible with pg-boss 12.42.0, schema version 49.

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
- CI: fmt, clippy, tests on Postgres 18, MSRV 1.94, docs, cargo-deny and cargo-audit.

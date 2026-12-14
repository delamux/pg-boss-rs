# Roadmap

pg-boss-rs covers pg-boss 12.42.0 end to end: jobs, queue policies, workers, flows, schedules, pub/sub, maintenance, migrations 25→49 with rollbacks, events, spies, graceful stop, the CLI and optional OpenTelemetry. What remains is listed here in the order it is planned.

## Phase 0: repository

- [x] Initial commit on `main`
- [x] Docs present the project as inspired by pg-boss
- [ ] GitHub Actions CI with a Postgres 18 service: fmt, clippy (default and `--all-features`), tests, MSRV
- [ ] `cargo-deny` and `cargo-audit` in CI

## Phase 1: remaining parity with pg-boss

- [ ] Per-job cancellation token, tripped by the handler timeout and by a lost claim in the heartbeat (upstream `job.signal`). Today the handler task is aborted at the deadline.
- [ ] `send` span for jobs created by the scheduler, and per-job settle spans
- [ ] `trueUp` of the monitor backoff interval
- [ ] Integration test for the `IndexBloat` warning
- [ ] Injectable `Clock` for time-dependent tests

## Phase 2: Rust ergonomics

- [ ] Typed API on top of the `serde_json::Value` one: `send_typed::<T: Serialize>`, `work_typed::<T: DeserializeOwned>`
- [ ] Middleware around handlers (logging, metrics, idempotency)
- [ ] `examples/`: basic worker, cron, flows, shutdown on `tokio::signal`, transactional send with sqlx
- [ ] docs.rs documentation with doctests

## Phase 3: production and publishing

- [ ] Throughput and latency benchmarks (criterion), compared with pg-boss on Node.js
- [ ] `metrics` feature that does not require OpenTelemetry
- [ ] Per-queue rate limit (jobs per second)
- [ ] CHANGELOG, semver policy, 0.1.0 on crates.io

## Phase 4: optional

- [ ] Payload encryption or compression
- [ ] Admin HTTP API or dashboard as a separate crate
- [ ] Property tests and fuzzing for the domain parsers (cron, RRULE, options)
- [ ] Upper-case schema names

## Open questions

- Whether the typed API replaces or sits beside the `Value` API (proposal: beside it).
- The crate name on crates.io: `pg-boss` may clash with the original project's name.
- The xmin horizon test assumes its transaction is the oldest on the server, so CI needs a dedicated database.

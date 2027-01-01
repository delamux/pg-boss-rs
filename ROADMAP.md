# Roadmap

pg-boss-rs covers pg-boss 12.42.0 end to end: jobs, queue policies, workers, flows, schedules, pub/sub, maintenance, migrations 25→49 with rollbacks, events, spies, graceful stop, the CLI and optional OpenTelemetry. What remains is listed here in the order it is planned.

## Phase 0: repository

- [x] Initial commit on `main`
- [x] Docs present the project as inspired by pg-boss
- [x] GitHub Actions CI with a Postgres 18 service: fmt, clippy (default and `--all-features`), tests, MSRV
- [x] `cargo-deny` and `cargo-audit` in CI

## Phase 1: remaining parity with pg-boss

A behavioural audit against pg-boss 12.42.0 found these runtime gaps, most important first.

Correctness and interoperability:

- [x] Per-job cancellation signal (`job.signal()`), tripped by the handler timeout, by a stop past its grace period, and by a lost claim in the heartbeat
- [x] Attempt fencing: `JobAttempt`, commands taking `Job`s or attempts, `CommandResponse::settled`, fenced worker settles and heartbeats, fenced transactional completion that rolls back when a claim is gone
- [x] Settle retries on connection errors (250 ms, then 1 s)
- [x] `complete_with` and `CompleteOptions::include_queued`
- [x] Caller-supplied connection or transaction for send, insert, fetch, complete, fail, cancel, update, upsert, flows and schedules (upstream `ConnectionOptions.db`): `boss.on(&mut tx)`
- [x] Clean up `job_dependency` rows whose jobs were deleted
- [x] Group concurrency re-checked after fetch, the excess handed back, and the window/hop fetch for large backlogs
- [x] Scheduled jobs: throttle slot pinned to the occurrence time, `singleton_next_slot`, send-it bridge rows and drain for Node instances older than 12.40, `schedule()` checks
- [x] `update()` sends NOTIFY
- [x] `upsert()` in one transaction with retries on serialization failure

Lifecycle, LISTEN and events:

- [x] LISTEN/NOTIFY: exponential backoff, `listen_notify_unavailable` warning, forced fetch after reconnect, heartbeat, `Listening { attempts }`
- [x] Start retries (`StartOptions.attempts`), `start_retry` and `schema_newer` warnings, serialized start/stop, stop guarded when already stopped
- [x] `Event::Bam`
- [x] `Event::Warning` carries its data

API options and methods:

- [x] `work` with job details (`include_metadata`)
- [x] `burst_when_ready_exceeds`
- [x] `supervise(name, reindex options)`
- [x] `delete_all_jobs()` with no name, and truncation for partitioned queues
- [x] Instance registry: crash recount, worker fold, metrics, config labels
- [x] Queue fields: deltas, wait and run bins, `ready_oldest_seconds`, `singletons_active`, `table`
- [x] Job details: `blocked`, `blocking`, `pending_dependencies`
- [x] `get_queues(names)`, `off_work` without waiting, `notify_worker` by worker id, schedule key filters

Behaviour and validation:

- [x] `slow_query` warnings around every maintenance statement
- [x] Only the cron claim holder ticks second-precision schedules
- [x] Claim timers anchored to the claim (cron, bam, flow and supervisor), and monitor `trueUp`
- [x] Option checks: `bam_interval` at least 10 s, `clock_monitor_interval` 1 to 600 s, fractional percentiles

Telemetry and tests:

- [x] `send` span for jobs created by the scheduler, and per-job settle spans
- [x] Integration test for the `IndexBloat` warning
- [x] Injectable `Clock` for time-dependent tests

## Phase 2: Rust ergonomics

- [x] Typed API beside the `serde_json::Value` one: typed queues (`boss.queue::<T>(name)`) and `send_typed::<T: Serialize>` for one-off typed payloads (`work_typed` folded into `TypedQueue::work` in 0.6)
- [x] Middleware around handlers (logging, metrics, idempotency)
- [x] `examples/`: basic worker, cron, flows, shutdown on `tokio::signal`, transactional send with sqlx
- [x] docs.rs documentation with doctests

## Phase 3: production and publishing

- [x] Throughput and latency benchmarks (criterion)
- [x] The same benchmarks against pg-boss on Node.js (`benches/node`; results in the docs)
- [x] `metrics` feature that does not require OpenTelemetry
- [x] Per-worker rate limit (`WorkOptions::rate_limit`, a token bucket shared by the worker's loops)
- [x] CHANGELOG and semver policy
- [x] 0.1.0 on crates.io as `pg-boss-rs`
- [x] 0.2.0: own value types (`JobId` and the other ids, `Timestamp`, `TimeZone`, `Payload`,
  `EventStream`) in the public API; chrono, chrono-tz, croner, rrule and OpenTelemetry confined
  to `src/adapters/`, checked by `tests/architecture.rs`
- [x] 0.3.0: typed queues, leases, permanent errors, job progress, payload codecs, CPU-bound
  handlers, and RRULE schedules that follow pg-boss across DST
- [x] 0.4.0: `Unavailable` errors that keep a job's retries while its service is down, and a
  per-worker circuit breaker
- [x] 0.5.0: a public API that follows the Rust API Guidelines (no `get_` prefix, `_with`
  variants for options, `Page`, `SchemaSetup`), `#[non_exhaustive]` public enums, and per-job
  postpone
- [x] 0.6.0: API cleanup ahead of 1.0: `MigrationOutcome`, three-parameter `_with` methods,
  `OffWorkOptions` setters, and typed workers only through `TypedQueue`
- [x] 0.6.1: docs.rs documents every feature
- [x] 0.7.0: the 1.0 candidate: `FromStr` on the value types, a compiled book, docs.rs
  examples, cargo-semver-checks in CI and a written MSRV policy
- [x] 0.7.1: two timing tests that failed under load wait for the outcome instead

## Phase 4: optional

- [x] 0.2.1: internal sqlx port: statements, rows and execution behind the crate's own `Db`
  trait, sqlx confined to `src/adapters/sql_sqlx/` (the CLI in `src/bin/` excepted), no public
  API change; wrapping the remaining public sqlx types (`PgPool`, `PgConnection`,
  `JobTransaction`, `Error::Database`) is left for 0.3.0
- [x] Internal tokio port: tasks, timers, channels and locks behind the crate's own runtime port
  (`src/rt.rs`), tokio and tokio-util confined to `src/adapters/rt_tokio.rs` (the CLI in
  `src/bin/` excepted), no public API change; the two public tokio types (`JobSignal::token`'s
  `CancellationToken` and `EventStreamError`'s `From` tokio's broadcast `RecvError`) are kept
- [x] Time adapter on jiff instead of chrono and chrono-tz (`src/adapters/time_jiff.rs`); croner
  works on jiff directly, rrule still pulls chrono and chrono-tz inside its adapter
- [x] ~~RRULE engine without chrono~~ dropped: rrule, chrono and chrono-tz are mature and stay,
  behind the `RuleEngine` port; a young jiff-based engine or our own RFC 5545 engine is not worth
  trading for them (decided 2026-12-17)
- [x] Hourly and sub-hourly RRULEs run every real hour through a fall-back transition, like cron:
  the adapter adds the second pass rrule leaves out, since rrule walks wall-clock time
- [x] RRULEs match pg-boss across DST, found by a rust-anything differential run against
  `rrule.ts`: sub-daily rules step in real time, a wall time in a spring-forward gap is skipped
  (RFC 5545), and COUNT needs a DTSTART of its own
- [x] RSCALE and SKIP (RFC 7529) in the Gregorian calendar, which the rrule crate does not read:
  `SKIP=BACKWARD` and `FORWARD` move a day a month lacks, also where pg-boss's rrule-temporal
  ignores SKIP (`FREQ=MONTHLY;BYMONTHDAY=31`). Other calendars (`RSCALE=HEBREW`, ...) and SKIP
  with BYDAY, BYSETPOS, BYYEARDAY or BYWEEKNO are refused
- [x] Transactional workers recognise jobs the handler settled itself through `boss.on(&mut tx)` (upstream `#handlerSettledJobs`)
- [x] Spy records for `insert` taken from the sent rows, like `send`, instead of a read-back

- [x] Property tests and fuzzing for the domain parsers (cron, RRULE, options)
- [x] Upper-case schema names: bare names fold to lower case, quoted ones are used verbatim, as in
  pg-boss

## Phase 5: what Rust makes possible

Features a Node library cannot offer, or only with much more effort. Each one sits beside the
current API, so none of them needs a breaking release.

- [x] Typed queues: `boss.queue::<Email>("emails")` binds a queue name to its payload type, so
  `send` and `work` on the handle do not compile with the wrong type
- [x] Typed flows: `TypedQueue::flow_job` builds flow jobs with typed payloads, and
  `dependency_outputs` with `output_as::<T>()` reads the outputs of the jobs a job waited for
- [x] Job leases: `lease` returns `#[must_use]` `JobLease`s that settle nothing by themselves but,
  when dropped unsettled, fail their job at once (fenced by the attempt) instead of waiting for
  the expiration
- [x] Typed leases: `TypedQueue::lease` returns `TypedLease<T>`s, leases over typed jobs
- [x] CPU-bound handlers: `work_blocking` (and `TypedQueue::work_blocking`) runs a synchronous
  handler on the blocking pool, so heavy jobs use every core without starving the async workers
- [x] ~~Bulk insert through `COPY ... FROM STDIN BINARY`~~ dropped after measuring: inserting
  100,000 jobs on a local Postgres takes 1.3–1.6 s even with a raw binary `COPY` straight into
  the job table, against 1.7–1.8 s through the JSON parameter `insert` uses, because the cost is
  in the job table's indexes rather than in the transport. A faithful `COPY` would also have to
  stage rows and repeat every insert rule (queue defaults, singletons, upserts, notify)

## Phase 6: beyond pg-boss

- [x] Job progress: `boss.progress(name, &job, Progress::new(0.4)?.with_message("step 2"))`, stored
  under the `progress` key of the output (no schema change, Node-compatible) and emitted as an event
- [x] Payload codecs: `boss.queue::<T>(name)?.with_codec(Zstd::default().then(AesGcm::new(..)?))`,
  a `PayloadCodec` trait with AES-256-GCM (key rotation by key id) and zstd behind the
  `codec-aes-gcm` and `codec-zstd` features; the payload is stored as a jsonb envelope, so no
  schema change
- [x] Unavailable services: `Unavailable::new(error).retry_after(delay)` puts jobs back to wait
  for a service without spending a retry, bounded by their retention (not in pg-boss)
- [x] Circuit breaker per worker: `WorkOptions::circuit_breaker` stops fetching after so many
  `Unavailable` batches in a row and probes every cool down (local, no schema change; not in
  pg-boss)
- [x] Permanent errors: a handler returns `Err(Permanent::new(..).into())` to fail without spending
  retries

## Not planned

The database does most of the work of a job queue, so a change is only worth it when it is ours
to make and pays for its code. These were weighed and set aside:

- Faster `insert`: of the ~2.5 s 100,000 jobs take, the client spends ~70 ms; the rest is the
  job table's indexes and foreign keys, which are pg-boss's catalog. What is left to trim is
  below the 50 % bar for performance work.
- Settle and fetch in one statement: saves one round trip, which a local benchmark cannot show
  is worth the SQL; revisit only with a measured gain against a remote database.
- Rate limits shared by every instance: one more table and a hot row every worker contends on;
  the per-worker `WorkOptions::rate_limit` and group concurrency cover the common case.
- CockroachDB and Citus profiles: out of scope (see `CLAUDE.md`).

Parked until users ask for them: bindings for other languages (PyO3, magnus, C ABI), a
`pg-boss-server` binary with an HTTP API and a Prometheus endpoint, and an embedded PostgreSQL
for tests.

## Last: interoperability with Node pg-boss

- [x] CI test with both libraries on one database: jobs sent by Node and worked by Rust and the
  other way round, schedules created on one side and run by the other, and each accepting the
  other's migrations (`tests/node_interop.rs`, part of `cargo test`)

## Phase 7: toward 1.0

0.7 is the 1.0 candidate. The public root `pg_boss::` stays flat (decided 2026-12-31).

- [x] `FromStr` for `QueueName`, `SchemaName`, `CronExpression` and `EventName`, like the other
  value types
- [x] Every Rust snippet of the book compiled as a doctest
- [x] Examples on docs.rs for the main entry points
- [x] cargo-semver-checks in CI against the latest release
- [x] Written MSRV policy: it follows sqlx's and rises only in a minor release
- [ ] 1.0 once sqlx ships 1.0. sqlx types are part of the public API (`PgPool`,
  `JobTransaction`, `Error::Database`, `boss.on(&mut tx)`). Wrapping them would lose sharing your
  own sqlx transaction, and freezing on sqlx 0.x would turn every sqlx upgrade into a major
  release (decided 2026-12-31)

## Open questions

- chrono and chrono-tz are flagged unmaintained (RUSTSEC-2026-0543, RUSTSEC-2026-0555, ignored in `deny.toml`). Time is on jiff; they stay on purpose because rrule needs them (a mature engine, kept behind the `RuleEngine` port), and for the opt-in `chrono` interop feature.
- The xmin horizon test assumes its transaction is the oldest on the server, so CI needs a dedicated database.

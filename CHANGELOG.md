# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project follows
[Semantic Versioning](https://semver.org/spec/v2.0.0.html): before 1.0, a minor version may break
the API, and a patch version never does.

The database schema follows pg-boss: each release states the pg-boss version and schema version
it is compatible with.

## [Unreleased]

## [0.7.1] - 2027-01-01

Compatible with pg-boss 12.42.0, schema version 49. Tests only: no API or database change.

### Internal

- The scheduler test that checks only the claim holder sends second-precision schedules waits
  for five sends instead of counting them in a fixed 4.5 s window, so a slow start under load no
  longer fails it; it still fails when two clients send.
- The circuit breaker test that waits for every job to complete after the circuit closes gives
  them 30 s instead of 10 s, a deadline it leaves as soon as they are done, and says how many
  completed when it fails.

## [0.7.0] - 2027-01-01

Compatible with pg-boss 12.42.0, schema version 49. The 1.0 candidate: no breaking change and no
database change, so 0.6 and 0.7 clients, and pg-boss on Node.js, can share a schema.

### Added

- `FromStr` for `QueueName`, `SchemaName`, `CronExpression` and `EventName`, so
  `"emails".parse::<QueueName>()` works like the other value types; `TryFrom<&str>` stays and
  delegates to it.
- Examples on docs.rs for `PgBoss`, `PgBoss::send`, `PgBoss::work`, `PgBoss::schedule` and
  `TypedQueue::work`.

### Fixed

- Book examples that did not compile: the quick start missed its `DrainOptions` import, the job
  progress example moved the client it was still borrowing, and the event stream example did not
  match every `EventStreamError`.

### Internal

- A CI job runs cargo-semver-checks against the latest release on crates.io.
- The MSRV policy is written down in the README and the book: the MSRV follows sqlx's and
  rises only in a minor release.
- Every Rust snippet of the book in `docs/src` is compiled by `cargo test` as a doctest, with
  hidden scaffolding lines, so the guide cannot drift from the API again.

## [0.6.1] - 2026-12-31

Compatible with pg-boss 12.42.0, schema version 49. Documentation only: no API or database
change.

### Fixed

- docs.rs builds the documentation with every feature, so the payload codecs (`AesGcm`, `Zstd`)
  and the `chrono`, `opentelemetry` and `metrics` integrations show on the crate's pages.
- The README no longer says schema names must be lower-case bare identifiers: since 0.3.0 a bare
  name folds to lower case and a quoted name is used as written, as in pg-boss.

## [0.6.0] - 2026-12-24

Compatible with pg-boss 12.42.0, schema version 49. An API cleanup ahead of 1.0: no
database change, so 0.5 and 0.6 clients, and pg-boss on Node.js, can share a schema.

### Upgrading from 0.5

| 0.5 | 0.6 |
|---|---|
| `admin.migrate(v).await?` → `Ok(())` / `Err(FailedBuild)` | `MigrationOutcome::Complete` / `MigrationOutcome::BuildsPending(FailedBuild)` |
| `schedule_with(name, cron, data, options)` | `schedule_with(name, cron, ScheduleOptions::builder().data(data)…)` |
| `complete_with(name, jobs, output, CompleteOptions { include_queued: true })` | `complete_with(name, jobs, CompleteOptions::default().output(output).include_queued())` |
| `OffWorkOptions { id: Some(id), wait: false }` | `OffWorkOptions::default().worker(id).no_wait()` |
| `boss.work_typed(name, options, handler)` | `boss.queue::<T>(name)?.work(options, handler)` |

### Breaking

- `SchemaAdmin::migrate` returns `MigrationOutcome` instead of a `Result` nested in another: the
  migration commits before its index builds run, so a failed build is an outcome, not an error.
- `schedule_with` and `complete_with` take three parameters: the payload moves into
  `ScheduleOptionsBuilder::data` and `CompleteOptions::output`. `schedule` and `complete` still
  take it as an argument.
- `CompleteOptions` has private fields and an `include_queued()` setter instead of a public `bool`.
- `OffWorkOptions` has private fields and `worker(id)` and `no_wait()` setters.
- `work_typed` is removed: it was `boss.queue::<T>(name)?.work(..)` under another name. Typed
  workers go through `TypedQueue`, which also carries the queue's codec. `send_typed` stays: it
  sends one typed value without binding the queue to a type.

## [0.5.0] - 2026-12-24

Compatible with pg-boss 12.42.0, schema version 49.

The public API now follows the [Rust API Guidelines](https://rust-lang.github.io/api-guidelines/)
instead of mirroring pg-boss's names. The database schema is unchanged: 0.4 and 0.5 clients, and
pg-boss on Node.js, can share it.

### Upgrading from 0.4

| 0.4 | 0.5 |
|---|---|
| `send(name, data, SendOptions::default())` | `send(name, data)` |
| `send(name, data, options)` | `send_with(name, data, options)` |
| `publish`, `schedule`, `send_typed`, `TypedQueue::send` with options | the same name with `_with` |
| `send_after(name, data, options, start)` | `send_with(name, data, SendOptions::builder().start_after(start).build()?)` |
| `send_throttled(name, data, options, slot, key)` | `send_with` with `.throttle(slot).singleton_key(key)` |
| `send_debounced(name, data, options, slot, key)` | `send_with` with `.debounce(slot).singleton_key(key)` |
| `SendOptionsBuilder::singleton(slot)` / `singleton_next_slot(slot)` | `throttle(slot)` / `debounce(slot)` |
| `get_queue`, `get_job_by_id`, `get_schedule` | `find_queue`, `find_job`, `find_schedule` |
| `get_queues`, `get_warnings`, `get_instances`, `get_queue_stats`, `get_bam_status`, `get_bam_entries`, `get_spy`, `get_wip_data` | the name without `get_` (`get_wip_data` is `wip`) |
| `get_queues_by_name(&[..])` | `queues_named(names)` |
| `get_queues_page(after, limit)` | `queues_page(Page::default().after(..).limit(..))` |
| `get_dependencies` / `get_dependents` / `dependency_outputs(name, id, after, limit)` | `dependencies` / `dependents` / `dependency_outputs(name, id, page)` |
| `get_blocked_keys(name, after, limit)` | `blocked_keys(name, page)` |
| `get_schedules(None, after, limit)` / `get_schedules(Some(name), ..)` | `schedules(page)` / `queue_schedules(name, page)` |
| `get_subscriptions(None, ..)` / `get_subscriptions(Some(event), ..)` | `subscriptions(page)` / `event_subscriptions(event, page)` |
| `preview_schedule(cron, timezone, from, count)` | `preview_schedule(cron)` or `preview_schedule_with(cron, PreviewOptions::default().timezone(..).from(..).count(..))` |
| `drain(None, None)` / `drain(Some(name), Some(timeout))` | `drain()` / `drain_with(DrainOptions::queue(name)?.timeout(timeout))` |
| `get_reindex_commands(None)` / `get_reindex_commands(Some(options))` | `reindex_commands()` / `reindex_commands_with(options)` |
| `start()` → `Option<i32>` | `start()` → `SchemaSetup` (`Installed`, `Migrated { from }`, `Current`, `Newer { version }`) |
| `queue_stat_retention_days(days)` / `warning_retention_days(days)` | `queue_stat_retention(Duration)` / `warning_retention(Duration)` |
| `SchemaAdmin::indexes(false)` / `indexes(true)` | `bloated_indexes()` / `job_indexes()` |
| `SchemaAdmin::reindex_commands(targets, true / false)` | `reindex_commands(targets, StubOwner::AnyRole / CurrentRole)` |
| `InvalidOption { option: "singleton" }` / `"singleton_next_slot"` | `"throttle"` / `"debounce"` |

### Breaking

- Every public enum is `#[non_exhaustive]`, as the project's rules always said they would be:
  `Backoff`, `BamStatus`, `JobOutcome`, `JobRefs`, `JobState`, `JobTarget`, `KeyMatch`,
  `MissedPolicy`, `Patch`, `QueuePolicy`, `ScheduleKind`, `SchedulePrecision`, `SpyState`,
  `StartAfter`, `StatsAggregate`, `StatsBucket`, `WarningType` and `WorkerState`. Building their
  variants is unchanged; a `match` on one outside this crate needs a `_ =>` arm. From now on a
  release can add a variant without breaking anyone, and an architecture test keeps it that way.

### Added

- `JobResult::postponed(id, output, retry_after)` and `JobOutcome::Postponed`: a per-job handler
  puts a single job back to wait for a service without spending a retry, as `Unavailable` does
  for a whole batch. pg-boss on Node.js has no counterpart.
- The guide explains at-least-once delivery and how to make handlers safe to run twice.

### Changed

- A typed worker whose handler fails with `Unavailable` postpones the jobs it handed to the
  handler and fails those whose payload could not be read, instead of postponing them all.

## [0.4.0] - 2026-12-24

Compatible with pg-boss 12.42.0, schema version 49. No database change: 0.3 and 0.4 clients, and
pg-boss on Node.js, can share a schema. Nothing breaks: code that builds against 0.3 builds
against 0.4 unchanged.

This release lets workers ride out a service that is down: `Unavailable` keeps the jobs' retries
while they wait, and a circuit breaker stops a worker from calling the service at all until it is
back. Neither exists in pg-boss on Node.js.

### Added

- Unavailable services: a handler error wrapped in `Unavailable` puts the batch's jobs back in
  their queue without spending a retry, for failures that are not the job's fault, such as a mail
  provider that is down or an API out of credit. They run again after
  `Unavailable::retry_after`, or the queue's retry delay and backoff, and still expire when their
  retention runs out, counted from when they were sent. A `Permanent` in the same error chain
  wins. Plain, typed and blocking workers honour it. pg-boss on Node.js has no counterpart; Node
  workers fetch a postponed job without counting an attempt.
- Circuit breaker: `WorkOptions::circuit_breaker(CircuitBreaker::new(failures, cool_down)?)`
  stops a worker from fetching after so many `Unavailable` batches in a row, so the queue's jobs
  wait untouched instead of each calling a service that is down, and lets one job through every
  `cool_down` to probe. Only `Unavailable` counts. It is off by default, local to the `work` call
  like the rate limit, and emits `Event::CircuitOpened` and `Event::CircuitClosed`. pg-boss on
  Node.js has no counterpart.

## [0.3.0] - 2026-12-24

Compatible with pg-boss 12.42.0, schema version 49. No database change: 0.2 and 0.3 clients, and
pg-boss on Node.js, can share a schema.

This release adds typed queues, leases, permanent errors, job progress, payload codecs and
CPU-bound handlers, and makes RRULE schedules follow pg-boss across daylight-saving transitions.

### Upgrading from 0.2

- Replace `signal.token()` with `signal.cancelled().await` or `signal.is_cancelled()`.
- Code that matches the error of `JobId::from_str` (or another id) as `uuid::Error` now gets a
  `ParseIdError`.
- Look for RRULE schedules that use `COUNT` without a `DTSTART` line: they are now invalid, and
  the cron pass skips them with a warning. They never sent a job under 0.2 either; add a
  `DTSTART` to make them run. `SELECT name, key, cron FROM {schema}.schedule WHERE cron LIKE
  '%COUNT=%' AND cron NOT LIKE '%DTSTART%'` lists them.
- RRULE schedules whose wall time falls in a spring-forward gap, and hourly or minutely RRULEs
  with an `INTERVAL` above 1, may run at different instants around a DST transition (see below).
  Use `preview_schedule` to check the dates a schedule will run on.

### Breaking

- `JobSignal::token()` is removed, as announced when it was deprecated in 0.2.0. Use
  `JobSignal::cancelled()` or `JobSignal::is_cancelled()`; the signal no longer exposes
  tokio-util.
- Parsing an id (`JobId`, `WorkerId`, `InstanceId`, `WarningId`, `BamId`) from text fails with
  the new `ParseIdError` instead of `uuid::Error`. Its message names the text it refused. The
  conversions to and from `uuid::Uuid` stay.
- RRULE schedules behave differently around DST and with `COUNT`, matching RFC 5545 and pg-boss:
  - An RRULE wall time that a spring-forward gap skips no longer runs an hour late: it does not run
    that day and does not count toward `COUNT`, as RFC 5545 requires and pg-boss does.
  - RRULEs that step by the hour or less step in real time across DST, as pg-boss does:
    `FREQ=HOURLY;INTERVAL=2` runs every two real hours on both sides of a transition instead of
    keeping even wall-clock hours, with `BYHOUR`, `BYDAY` and the other parts read in local time.
  - An RRULE with `COUNT` and no `DTSTART` of its own is rejected, as pg-boss does. It counted
    from the epoch anchor, so it parsed but never sent anything.

### Added

- Benchmarks comparable with pg-boss on Node.js: `cargo bench --bench compare` mirrors
  `benches/node/bench.mjs` one for one, and `cargo bench --bench schedule` with
  `npm run bench:schedule` compares the schedule engines.
- RRULEs read RSCALE and SKIP (RFC 7529) in the Gregorian calendar: with
  `RSCALE=GREGORIAN;FREQ=MONTHLY;BYMONTHDAY=31;SKIP=BACKWARD` a schedule runs on the last day of
  the months without a 31st, and with `SKIP=FORWARD` on the first day of the next month. Other
  calendars, SKIP without RSCALE, and SKIP with BYDAY, BYSETPOS, BYYEARDAY or BYWEEKNO are
  refused.
- Payload codecs: `boss.queue::<T>(name)?.with_codec(codec)` stores the queue's payloads through
  a `PayloadCodec`, as a jsonb envelope `{"$codec": name, "payload": base64}`, so the schema does
  not change. Its `send`, `flow_job`, `fetch`, `lease` and `work` encode and decode on their own;
  a payload the codec cannot decode (plain, from another codec, altered) fails with a
  `PayloadError` output like one that does not deserialize. Two codecs ship behind features:
  `AesGcm` (`codec-aes-gcm`, AES-256-GCM with a key id per payload for rotation) and `Zstd`
  (`codec-zstd`); `a.then(b)` chains them. The new `Error::Codec` carries a `CodecError`.
- Job progress: `boss.progress(name, &job, Progress::new(0.4)?.with_message("step 2"))` stores
  how far a running job has come under the `progress` key of its output, without a schema change,
  so it stays compatible with pg-boss on Node. `JobDetails::progress()` reads it back from any
  process. It is fenced by the attempt like the other settle commands, refreshes the heartbeat,
  keeps what a failed attempt left in the output, and emits `Event::Progress`. Settling the job
  replaces the output, progress included.
- CPU-bound handlers: `boss.work_blocking(name, options, handler)` and
  `TypedQueue::work_blocking` take a synchronous handler and run each batch on the runtime's
  blocking pool, so heavy jobs do not stall the async workers. Errors, permanent errors and
  panics are handled as for async handlers.
- Typed flows: `TypedQueue::flow_job(reference, &data)` builds a `FlowJob` whose payload is
  checked by the compiler, and `boss.dependency_outputs(name, id, after, limit)` lists the jobs a
  job waits for with the output each completed with, in one query. `DependencyOutput::output_as`
  deserializes an output into any serde type.
- Job leases: `boss.lease(name, options)` fetches like `fetch` but returns `JobLease`s. A lease
  is settled with `complete` or `fail`, given back with `release` (the job returns to its queue
  without spending a retry, for work given up on purpose, such as at shutdown), or ended with
  `into_job`; dropped unsettled (an early
  `?`, a panic, a cancelled future), it fails its job at once with a `LeaseDropped` output
  instead of leaving it active until it expires. Every command is fenced by the fetched attempt.
  `TypedQueue::lease` returns `TypedLease<T>`s, with the payload deserialized; a payload of
  another type is failed with a `PayloadError` output, as `TypedQueue::fetch` does.
- Permanent errors: a handler error wrapped in `Permanent` (anywhere in its `source()` chain)
  fails the batch's jobs for good, skipping the retries they have left and moving them to their
  dead letter queue. Plain, typed and transactional workers all honour it.
- Typed queues: `boss.queue::<T>(name)` returns a `TypedQueue<T>` whose `send` takes only `&T`,
  so a payload of the wrong type does not compile, and whose `fetch` and `work` deserialize into
  `T`. A fetched job whose payload does not deserialize is failed with a `PayloadError` output,
  as typed workers already do.
- Schema names as pg-boss reads them. A bare name may hold upper-case letters and is folded to
  lower case (`MySchema` is the schema `myschema`); a double-quoted name (`"My Schema"`) is used
  verbatim. `SchemaName::resolved` gives the name in the catalog, and `Display` the identifier
  as Postgres prints it. The NOTIFY channel and the advisory lock keys still hash the configured
  text, so they match pg-boss instances on the same schema configured the same way.
- An interoperability test, run in CI, with pg-boss 12.42.0 on Node.js and pg-boss-rs on one
  database: jobs and retries crossing both ways, a dead letter from a Rust permanent error
  fetched by Node, schedules created on one side and run by the other, and a schema Rust rolled
  back to version 25 migrated by Node and then worked, its deferred index builds finished, by Rust.
- Property tests for the domain parsers (`proptest`) and cargo-fuzz targets for cron, RRULE,
  options and timestamps under `fuzz/`, documented in the book.

### Fixed

- Hourly, minutely and secondly RRULEs that do not pin their hours with `BYHOUR` run every real
  hour through a fall-back DST transition, as cron does: the repeated wall times run in both
  passes. An RDATE in the overlap still runs once, and an EXDATE can exclude the second pass alone.
- A frequent RRULE read from a point inside a fall-back overlap returned no occurrences, because
  the start it was re-anchored to fell on a repeated wall time that rrule refuses.
- A MINUTELY or SECONDLY RRULE with `BYHOUR` (or a SECONDLY one with `BYMINUTE`) kept the phase
  of its INTERVAL only until the first hour it filtered out: rrule skips those hours one at a
  time.
- Retrying a queue delete no longer overflows on attempt 0, and its waits, like those between
  start and listener attempts, double through one saturating helper.
- The jobs a flow job depends on keep the order they were declared in.
- A failed lookup of a queue's next deferred job is reported as an `Error` event from the
  worker, not only logged. A job lease dropped outside a runtime logs that its job stays active
  until it expires.
- Error events document every source they can name: `bam`, `cron`, `fetch`, `flow`, `lease`,
  `notify`, `queue_cache`, `registrar`, `reindex`, `supervise` and `worker`.
- A panic while the client held one of its in-memory locks (workers, wakers, the queue cache,
  drain and spy state, group and rate limits) no longer turns later uses of that state into
  silent no-ops: a drain could report done early, local group concurrency and the rate limit
  could go unenforced, and a new worker could go untracked and never be stopped. The lock is now
  taken back and the state used as it stands.
- Schema drift detection no longer reports pg-boss's own functions as changed on a schema that
  pg-boss on Node.js installed: function bodies laid out on other lines, with or without spaces
  inside parentheses, compare equal.
- An hourly or sub-hourly RRULE no longer yields the end of a spring-forward gap twice.
- The previous occurrence of an RRULE is searched backwards from the instant it precedes, so a
  frequent rule (`FREQ=MINUTELY`, `SECONDLY`) no longer lists its whole past. A schedule with
  `MissedPolicy::Once` coming back from a long outage could stall the cron pass on it; the fuzzer
  found one taking minutes.
- A transactional worker whose handler settles jobs of its own batch through `boss.on(&mut tx)`
  (`complete`, `fail`, `cancel` or `delete_job`) now recognises them, as pg-boss does: those
  jobs keep the state and output the handler gave them, the rest of the batch completes, and the
  transaction commits. It used to read them as lost claims and roll the batch back. The worker
  tells them apart by the database session the settle ran on, so a settle from any other
  connection still counts as a lost claim, and so does a handler settling with SQL of its own.
  Such a handler settle by plain ids is fenced to the attempts the batch was fetched at, so a
  stale handler cannot settle a newer attempt of its job. The rollback message now names both
  readings. A transactional batch runs one extra statement only when it has no transaction
  bound to apply; otherwise the session is read with the bound.
- A spy's created record for `insert` comes from the jobs sent, like `send`, instead of reading
  the jobs back: a worker woken by the insert could already hold a job, and its created state
  never showed. While a spy watches the queue, every inserted job gets its id before the insert,
  so the data stays matched to its job when conflicts skip some of them.

### Changed (internal)

- tokio sits behind a runtime port. The crate spawns, sleeps, times out and waits on channels and
  locks through its own `rt` module (`Task`, `spawn`, `sleep`, `sleep_until`, `interval_at`,
  `timeout`, `timeout_at`, `Instant`, `Notify`, `Mutex`, `watch`, `oneshot`, and a `Broadcast`
  with its own errors under `EventStream`); `src/adapters/rt_tokio.rs` implements it on tokio and
  tokio-util. `select!` is tokio's, re-exported by the adapter, and pinning uses `std::pin::pin!`.
  `tests/architecture.rs` now confines `tokio` and `tokio_util` to `src/adapters/` too, except
  in the CLI's `src/bin/`, which keeps `#[tokio::main]`. No behaviour change, and the public API
  is the same apart from the removal of `JobSignal::token` listed above: `EventStreamError` still
  converts from tokio's broadcast `RecvError`. Timers still run on
  tokio's clock, so `tokio::time::pause` keeps driving a client in tests.
- Time runs on jiff instead of chrono and chrono-tz: `src/adapters/time_jiff.rs` replaces
  `time_chrono.rs`, croner works on jiff values directly, and `tests/architecture.rs` confines
  `jiff` to `src/adapters/`. Timestamp text and serde output are unchanged across the whole range
  up to `Timestamp::MAX`, and cron and RRULE keep their daylight-saving behaviour, now pinned by
  tests for both transitions. chrono and chrono-tz stay in the tree only through rrule, and as
  an optional dependency for the `chrono` feature, which keeps its conversions.
- SQL statements name job states, queue policies and BAM statuses through `JobState`,
  `QueuePolicy` and `BamStatus` instead of quoted strings, so renaming a value cannot leave a
  stale one in a statement. The SQL sent is unchanged. `as_str` on the three enums is now a
  `const fn`.

## [0.2.1] - 2026-12-14

Compatible with pg-boss 12.42.0, schema version 49. No database change and no breaking change:
the public API is the same as 0.2.0, plus two helpers on `Error`.

### Changed

- Internal: sqlx sits behind a SQL port. The crate builds `Statement`s (the plans' SQL text plus
  typed parameters), runs them on its own `Db` trait and reads rows through its own `FromRow`;
  `src/adapters/sql_sqlx/` implements that port on sqlx, together with the LISTEN/NOTIFY
  connection, pool construction, transactions and advisory-lock scripts, and the inspection of
  driver errors. `tests/architecture.rs` now keeps `sqlx` out of the rest of the library too.
  The SQL text is unchanged.
- The `pg-boss` command line still opens its own pool with sqlx, since it builds it from discrete
  connection settings and an SSL mode that the library only accepts as a pool; the architecture
  test exempts `src/bin/`.

### Added

- `Error::sql_state`: the SQLSTATE of an error the server reported, such as `"23505"`, so callers
  need not match on `sqlx::Error`.
- `Error::is_transient`: whether running the statement again may succeed: the connection went
  away (`Error::is_connection`), or the server refused the transaction for a serialization
  failure or a deadlock.

### Notes

- The remaining public sqlx surface is the interop that callers pass in or get back:
  `PgBoss::pool() -> &PgPool`, `PgBossBuilder::pool(PgPool)`, `SchemaAdmin::new(PgPool, ..)`,
  `PgBoss::on(&mut PgConnection)`, `JobTransaction` (`sqlx::Transaction<'static, Postgres>`)
  and `Error::Database(sqlx::Error)` with its `From<sqlx::Error>`. Changing those would break
  callers, so they stay as they are until 0.3.0 wraps them in the crate's own types.

## [0.2.0] - 2026-12-14

Compatible with pg-boss 12.42.0, schema version 49. No database change: 0.1 and 0.2 clients can
share a schema.

This release replaces the third-party types of the public API with the crate's own value types,
so the libraries behind them (chrono, chrono-tz, croner, rrule) can change without breaking
callers. It is a breaking release; the migration guide below lists every change.

### Changed

- Ids are value objects: `JobId`, `WorkerId`, `InstanceId`, `WarningId` and `BamId` replace
  `uuid::Uuid` everywhere in the API.
- Instants are `Timestamp` (UTC, microsecond precision) instead of `chrono::DateTime<Utc>`.
  `Job::singleton_on` returns `Option<Timestamp>` instead of `Option<NaiveDateTime>`, reading
  the column's wall time as UTC.
- `Clock::now` returns a `Timestamp`.
- `PgBoss::events` returns an `EventStream` instead of a `tokio::sync::broadcast::Receiver`.
- Cron and RRULE evaluation, calendar work, the sqlx encoding of the new types and the
  OpenTelemetry integration live in `src/adapters/`; `tests/architecture.rs` keeps chrono,
  chrono-tz, croner, rrule and opentelemetry out of the rest of the crate.

### Added

- `TimeZone`, a validated IANA zone, and `ParseTimestampError`.
- `Payload`, an alias of `serde_json::Value`, used in the send and job signatures.
- `EventStream::recv`, `try_recv` and `resubscribe`, and `EventStreamError` (`Lagged`, `Closed`).
- `chrono` feature (off by default): `From<Timestamp> for chrono::DateTime<Utc>` and
  `TryFrom<chrono::DateTime<Utc>> for Timestamp` (with `TimestampOutOfRange`).

### Deprecated

- `JobSignal::token`: use `JobSignal::cancelled` and `JobSignal::is_cancelled`.

### Migration guide from 0.1

**Ids.** Every `Uuid` in the API is now a typed id:

| 0.1 | 0.2 |
|---|---|
| `send`, `insert`, `send_after`, `flow`, `fetch`, `Job::id`, `JobRefs`, `JobResult`, `CommandResponse`, `SendOptions::id`, `FindJobs`, `RedriveOptions::ids`, `Schedule::last_job_id`, `SpyJob::id` | `JobId` |
| `work`, `work_typed`, `work_per_job`, `work_transactional`, `off_work_by_id`, `notify_worker_by_id`, `OffWorkOptions::id`, `WipData::id` and `work_id` | `WorkerId` |
| `PgBoss::instance_id`, `Instance::id`, `InstancesQuery::new(after, ..)` | `InstanceId` |
| `PersistedWarning::id`, `WarningsQueryBuilder::after` | `WarningId` |
| `BamEntry::id`, `BamEvent::id`, `BamEntriesQuery::new(after, ..)` | `BamId` |

They print and parse like a UUID, serialize as the same string, and convert both ways:

```rust
let id: JobId = uuid.into();          // or JobId::from_uuid(uuid), or "…".parse()?
let uuid: Uuid = id.into();           // or *id.as_uuid()
let fresh = JobId::random();          // was Uuid::new_v4()
```

**Instants.** `chrono::DateTime<Utc>` becomes `Timestamp`, in every accessor and field
(`created_on`, `started_on`, `start_after`, `keep_until`, `captured_on`, ...) and argument
(`StartAfter::At`, `RedriveOptionsBuilder::created_before`, `QueueStatsOptionsBuilder::from`
and `to`, `preview_schedule`'s `from` and its result).

| chrono | `Timestamp` |
|---|---|
| `Utc::now()` | `Timestamp::now()` |
| `at + Duration::hours(1)` | `at.checked_add(Duration::from_secs(3600))` or `saturating_add` |
| `later - earlier` | `later.duration_since(earlier)` (`None` when negative) |
| `at.timestamp_millis()` | `at.as_unix_millis()` (`as_unix_micros`, `as_unix_seconds`) |
| `DateTime::from_timestamp_millis(ms)` | `Timestamp::from_unix_millis(ms)` |
| `DateTime::parse_from_rfc3339(s)` | `s.parse::<Timestamp>()` |
| `at.to_rfc3339()` | `at.to_rfc3339()` or `at.to_string()` |

`Display` now prints RFC 3339 (`2026-12-14T09:00:00.250Z`) where chrono printed
`2026-12-14 09:00:00.250 UTC`; serde output is unchanged. Instants carry microseconds, the
precision PostgreSQL stores. Code that keeps chrono can enable the `chrono` feature and convert
at the edge with `DateTime::<Utc>::from(at)` and `Timestamp::try_from(datetime)?`.

**Clocks.** Implement `fn now(&self) -> Timestamp` for a custom `Clock`.

**Events.** `boss.events()` is an `EventStream`. `recv().await` works as before; match
`EventStreamError::Lagged(n)` and `EventStreamError::Closed` instead of
`broadcast::error::RecvError`. `try_recv()` returns `Ok(None)` when nothing is buffered.

**Cancellation.** Replace `signal.token()` with `signal.cancelled().await` or
`signal.is_cancelled()`. If a library needs a `CancellationToken`, create one and cancel it when
`cancelled()` resolves.

**Timezones.** `ScheduleOptionsBuilder::timezone` and `preview_schedule` take a `TimeZone`
instead of a name, so an unknown zone fails where it is parsed:
`.timezone("Europe/Madrid".parse()?)` and `preview_schedule(cron, Some(zone), from, count)`.
`Schedule::timezone()` still returns the stored name.

**Unchanged.** Payloads stay `serde_json::Value` (now also named `Payload`), and the `opentelemetry` and `metrics` features and their builder
methods keep their paths.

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

# Refactor spec

Everything the code review of 2026-12-15 found to replace, as a checklist. Each item says what is
there now, what replaces it, and how we know it is done. Items are grouped by theme and ordered by
priority inside each group; the order of the groups is the order of the work.

Ground rules for every item:

- TDD: a failing test first where behaviour changes; a pure refactor keeps the suite green.
- One theme per commit. `cargo test`, `cargo clippy --all-targets --all-features -D warnings` and
  `cargo doc -D warnings` pass before each commit.
- No public API change outside a minor release (0.3); items that need one say so.
- Libraries that give the domain what Rust lacks (dates, zones, cron, rrule) are used, not
  rewritten, but they reach the domain only through our own types, with the library inside
  `src/adapters/`. Every library stays behind an adapter so it can be replaced and stubbed.

---

## 1. Poisoned locks (correctness)

### 1.1 One way to take a std lock — [x]

- **Now:** ~56 sites use `mutex.lock().ok()`, `if let Ok(..) = mutex.lock()` or
  `.lock().map(..).unwrap_or(..)`. A lock poisoned by a panic then skips the update or reads a
  default without a word: a drain reports done early (`drain.rs`), group concurrency and the rate
  limit go unenforced (`worker.rs`), a new worker is never tracked and so never stopped
  (`client.rs:654`), shutdown fails no held jobs (`worker.rs:482,581`).
- **Replace with:** `crate::sync::Locked::locked()` for `Mutex`, and `Shared::reading()` /
  `writing()` for `RwLock`. They take the guard back from a poisoned lock
  (`unwrap_or_else(PoisonError::into_inner)`). Done: `src/sync.rs`, with its tests. Every call site
  is switched, the queue cache's `RwLock` and the OpenTelemetry adapter's locks included.
- **Call sites:** `client.rs` 18, `worker.rs` 10, `spy.rs` 9, `events.rs` 6, `nurse.rs` 4,
  `vacuum.rs` 4, `registrar.rs` 2, `drain.rs` 1, `adapters/telemetry_otel.rs` 1, and
  `host_metrics.rs` 1 plus `adapters/time_jiff.rs` 1, which already recover by hand and switch
  to the helper. Async locks (`rt::Mutex`) are left alone.
- **Knock-on simplifications:** `DrainBoard::with` returns `T`, not `Option<T>`, so its
  `.unwrap_or_default()` callers go. The `bool`/`Option` fallbacks in `events.rs`, `nurse.rs` and
  `registrar.rs` go too.
- **Done when:** `grep -rn "\.lock()" src` shows only `rt::Mutex` sites, the test code and
  `sync.rs`.

---

## 2. One definition of states and policies in SQL (no magic strings)

### 2.1 Job states in SQL come from `JobState` — [x]

- **Now:** 104 quoted state or policy literals in `src/plans/` outside migrations:
  - `jobs.rs` 24, `supervise.rs` 16, `fetch.rs` 13, `redrive.rs` 12, `install.rs` 9,
    `stats.rs` 7, `true_up.rs` 6, `queue.rs` 4, `update.rs` 4;
  - `job_table.rs`, `mod.rs` and `schedule.rs` have 2 each;
  - `drift.rs` and `flow.rs` have 1 each.
- **Replace with:**
  - `plans::job_table::state_in` becomes `pub(crate)` and moves to `plans/sql.rs`.
  - Add a `plans::sql::state(JobState) -> String` that quotes one state, plus named fragments
    for repeated sets: `live_states()` exists, and others are added the same way when used three
    or more times.
  - `format!` interpolates them; the SQL text produced is unchanged.
- **Proof:** each plan's existing unit test keeps its expected SQL, or gains one first. The
  conformance and integration suites are unchanged.
- **Done as:** `plans::sql` holds the quoted constants `CREATED` … `FAILED`, the policies and
  `BAM_COMPLETED`/`BAM_REJECTED`, built from each enum's `as_str` (now a `const fn`). It also
  holds `StatesIn` with `RETAINED_STATES` and `LIVE_STATES`. Templates read `state < {ACTIVE}`.
  Only test expectations keep literal SQL.
- **Out of scope:** `src/plans/migrations/` (34 literals). Migrations are frozen history: they
  must produce the SQL of their version even if an enum changes later.

### 2.2 Queue policies in SQL come from `QueuePolicy` — [x]

- Same as 2.1 for `'standard' | 'short' | 'singleton' | 'stately' | 'exclusive' |
  'key_strict_fifo'`, via `QueuePolicy::as_str`.

### 2.3 Public enums are `#[non_exhaustive]` — [ ] (0.3, breaking)

- **Now:** `JobState` and `QueuePolicy` are exhaustive. The house rule says otherwise.
- **Replace with:** `#[non_exhaustive]`. This breaks users who `match` exhaustively, so it waits
  for 0.3 and goes in the CHANGELOG.

---

## 3. Latent panics, casts and swallowed errors

### 3.1 Flow validation indexes maps — [x]

- **Now:** `domain/flow.rs:157-160` uses `ids[...]` and `names[parent]`. These are safe only
  because a check in another block ran first.
- **Replace with:** `.get(..)` with `?` into `Error`. While at it, split the ~90-line `try_from`
  (lines 75–165) into named steps: uniqueness, parents known, no cycles, ids assigned. Each step
  uses iterators with `try_for_each` and `?`.
- **Done:** lookups return `Error::InvalidFlow` instead of panicking, and `try_from` reads as
  named steps. A job's parents now keep their declared order. They were deduplicated through a
  `HashSet`, so the order was random; a test pins the new order.

### 3.2 `attempt - 1` underflow — [x]

- **Now:** `manager/queues.rs:340-341`; with `attempt == 0` it panics in debug and wraps in
  release.
- **Replace with:** `attempt.saturating_sub(1)` as part of 4.4 (one backoff helper), with a test
  for attempt 0.

### 3.3 Truncating `as` casts — [x]

- **Now:** `manager/fetch.rs:280` has `len() as u32`, and `worker.rs:599-600` has `as u32/u64`.
- **Replace with:** `u32::try_from(..).unwrap_or(u32::MAX)`, or the like, behind one helper
  where it repeats. About 8 copies of `try_from(i64).unwrap_or_default()` become one
  `non_negative(i64) -> u64`, kept beside the row mapping.
- **Done:** these now use `try_from` with an explicit bound: `fetch.rs` (window limit),
  `worker.rs` (drain counts) and `telemetry/metrics.rs`. The `f64 as i64` in `vacuum.rs` is gone
  with 3.4. The `i32 → u32` count conversions reuse `rows::count`.
- **Kept:** three `u64::try_from(i64).unwrap_or_default()` one-liners (redrive, delete queue,
  `CommandResponse`). One of them is in the domain, which cannot use `rows`, and a helper would
  save nothing. Integer-to-`f64` casts in statistics are kept: they lose only precision, which
  those figures do not need.

### 3.4 Errors read as "nothing" — [x]

- `manager/work.rs:238-250`: `.ok().flatten()` cannot tell "no job" from "query failed". It should
  propagate the error.
- `manager/flow.rs:262`: invalid queue names are dropped silently. They should become an error.
- `domain/vacuum`: a `last_vacuum` of `None` is read as `0.0`. "Never vacuumed" should be its own
  case.
- `nurse.rs:279`: the 6-tuple of evidence should be a named struct.
- The lease `Drop` without a runtime should log that the job was left to expire.
- **Done:**
  - `next_deferred_delay` returns `Result`, and the worker reports a failure on the event bus
    (`source: "worker"`) like its other errors before falling back to its polling interval.
  - The flow resolver keeps `QueueName`s instead of reparsing strings.
  - The last vacuum is an `Option<Timestamp>`, read as `timestamptz` straight from the catalog.
  - A lease dropped outside a runtime logs a warning.
- **Not needed:** the `nurse.rs` and `vacuum.rs` row tuples are only how the driver decodes a
  row. Each is turned into a named struct (`IndexBloat`, `TableStats`) in the same function.

---

## 4. DRY: one place for each piece of knowledge

### 4.1 Job/queue options JSON — [x]

- **Now:** three near-copies at `plans/jobs.rs:55`, `domain/job_update.rs:61` and
  `plans/queue.rs:276`, including the `retryDelayMax` builder (`plans/jobs.rs:130`,
  `domain/job_update.rs:119`, `plans/queue.rs:294`).
- **Replace with:** one `plans/payload.rs`, tested once. The domain gives the values; plans
  writes the JSON.
- **Done:** `plans/payload.rs` has `object`, `seconds`, `start_after`, `patched` and
  `settings_fields`, the seven settings jobs and queues share. `JobUpdate::payload` left the
  domain for `plans::update::job_update_payload`. A job insert now sends `retryDelayMax: null` for
  a backoff with no max, as updates do. The insert reads it through
  `COALESCE(x."retryDelayMax", q.retry_delay_max)`, so null and a missing key behave the same.

### 4.2 Settle commands — [-] not done

- **Now:** `complete_on`, `fail_on`, `cancel_on` and `delete_job_on` in `manager/jobs.rs`
  (~60 lines) share a shape.
- **Replace with:** one private `settle_with(plan, ...)`. The public methods stay as they are.
- **Decision:** not done. Each command builds a different plan (complete takes
  `include_queued`), binds a different output, and delete reads one more column and adjusts the
  retained count. A shared helper would need four parameters plus an async closure, against the
  0–3 parameter rule, to save about 15 lines. The shared part (`settle_command`) is already
  factored out.

### 4.3 `queue_named` and `queue_for` — [x]

- `manager/edit.rs:280` and `manager/jobs.rs:534` are identical. Keep `queue_for` and delete the
  other.
- **Done:** four more hand-written copies (`touch_on`, `insert_on`, `delete_all_jobs`,
  `delete_jobs_of`) use `queue_for` too.

### 4.4 Backoff and jitter — [x]

- **Now:** exponential backoff with a cap appears three times (`domain/lifecycle.rs:44,54`,
  `manager/queues.rs:340`). Jitter taken from a UUID appears twice (`manager/fetch.rs:540`,
  `manager/queues.rs:342`).
- **Replace with:** one pure `domain::retry::backoff(attempt, base, cap)`, and one
  `rt::random_below(n)` behind the runtime port, so tests can stub it.
- **Done as:** `domain::retry::doubled(base, doublings, max)`, pure and saturating, which the
  start, listen and delete-queue waits now use. Randomness is `adapters::random::below(n)`, in its
  own adapter (`random_uuid.rs`) rather than the runtime port, since it is not the runtime's.

### 4.5 Waiting for shutdown — [x]

- `select! { sleep, shutdown }` appears in 6 places. Replace it with one
  `rt::sleep_or_cancelled(duration, &token) -> bool`.
- **Done as:** `rt::nap(duration, &mut stop)` and `rt::nap_until(deadline, &mut stop)`, which
  return whether the whole wait passed. They are used in 7 places: the claim timer, the cron loop
  and clock monitor, the notifier, the registrar, the client's periodic tasks, and the worker's
  rate-limit wait.

### 4.6 Event sources and singleton-key error — [x]

- Event source literals (`"registrar"` ×4, `"cron"` ×4, …, ~17 in all) should become an
  `EventSource` enum with `as_str`.
- The singleton-key error built twice should become one constructor.
- **Done:**
  - `events::EventSource`, a crate-private enum, names the 11 sources. The public
    `Event::Error { source: &'static str }` is unchanged, and its doc now lists every value.
  - The key_strict_fifo rule is `QueuePolicy::check_singleton_key`. It was written three times:
    send, insert and upsert.

### 4.7 `wake_workers` after autocommit — [x]

- The repeated "run, then wake the queue's workers" pattern should become one helper.
- **Done as:** `PgBoss::wake_workers_after(db, name)`, which says why in one place. It is used by
  insert, upsert, restore and the group hop.

### 4.8 Test helpers — [x]

- **Now:** `boss_with_queue` ×11, `reaches` ×4, `next_matching`, `rewind` and `slow_polling` are
  copied across `tests/*.rs` (~120 lines).
- **Replace with:** `tests/common/mod.rs`.
- **Done:** `common` now has `boss_with_queue`, `boss_with_queue_options`, `state_of`, `reaches`
  and `next_matching`.
- **Kept local:** the two `slow_polling` copies differ (one also slows the notify polling). The
  three `rewind` helpers move different clocks. Each stays in its file.

### 4.9 Flaky BAM interop test — [x]

- `node_migrates_a_schema_rust_rolled_back_and_rust_works_on_it` failed about 1 run in 10, on
  55b8944 too.
- **Cause.** The test's Node script stops with `graceful: false`. When that stop lands mid
  `CREATE INDEX CONCURRENTLY`, Node abandons the build by design (`bam.ts`, Ending `abandon`): the
  server finishes the index, and the row stays `in_progress`. Two pg-boss rules then held the queue
  past the test's 30 s patience:
  1. a stale `in_progress` row is reclaimed only after `BAM_LIVENESS_GRACE_SECONDS` (5 minutes);
  2. a BAM pass claims pending rows first and then only pending ones, so the reclaim waits for the
     next pass, `BAM_INTERVAL` (60 s) later.
  A probe confirmed it: exactly the runs where Node left a row `in_progress` failed (3 of 40).
- **Not a library bug.** Rust behaves as pg-boss does.
- **Fixed in the test.**
  - It ages abandoned rows past the grace window, as it already freed `bam_on`.
  - It runs Rust's BAM at its shortest interval (10 s).
  - The liveness check still runs for real, and the test now covers Rust reclaiming a build that
    Node abandoned.
  - Result: 50 runs, Node abandoned a row in 4 of them, and none failed.

### 5.1 Domain ports, not engine names — [x]

- **Now:** the domain already owns its types and ports:
  - `Timestamp` and `TimeZone` are value objects;
  - `Recurrence` is the port that cron and rrule implement in `adapters/`.
- **Two leaks remain:**
  - `domain/schedule.rs:9` and `domain/recurrence.rs:4` name the concrete engine
    (`adapters::CronEngine`, `adapters::RuleEngine`) to parse text, so the domain picks the
    library.
  - `domain/time.rs:17` calls the time adapter's free functions.
- **Replace with:** parsing behind the port as well, through a domain trait implemented by the
  adapter (for example `RecurrenceParser`), wired in `adapters/mod.rs`. Domain code then names only
  domain items. The time adapter keeps a narrow, documented contract (`rfc3339`,
  `parse_rfc3339`, zones) that the domain calls through one module alias. That is acceptable as a
  port if the architecture test pins it.
- **Done when:** the architecture test (5.5) allows `domain → adapters` only through the named
  port aliases.
- **Done as:** `domain/engines.rs` is the one domain file that names `crate::adapters`. It
  re-exports `CronEngine`, `RuleEngine` and the `calendar` adapter. `time.rs`, `schedule.rs` and
  `recurrence.rs` go through it.
- **Not done:** a `dyn Recurrence` behind the domain types. `RecurrenceRule` and `Schedule` derive
  `Eq`/`Hash`/`Clone` over the engine, so dynamic dispatch would mean hand-written equality for
  no gain: the engines are already our own adapter types, and no library type reaches the domain.

### 5.2 `Job` depends on the runtime — [x]

- **Now:** `domain/job.rs:6` imports `crate::signal::JobSignal`, which wraps tokio-util's
  `CancellationToken`.
- **Replace with:** the signal lives on the handler context outside the domain, or the domain
  defines a small cancellation port that `signal.rs` implements. Pick whichever keeps the public
  `Job::signal()` working.
- **Done as:** `JobSignal` and `CancelReason` moved into `domain/signal.rs`. Their rules (why a
  signal tripped, per job or per batch) are domain rules. The token comes through
  `domain/engines.rs` as the runtime port's `CancellationToken`, the same seam as the calendar and
  cron engines. Public paths (`pg_boss::JobSignal`, `pg_boss::CancelReason`) are unchanged.

### 5.3 Transactions only in `db/` — [x]

- **Now:** `sql::begin` and `sql::commit` are called in `manager/flow.rs:108,117`,
  `manager/transactional.rs:97,133` and `manager/edit.rs:150,160`.
- **Replace with:** `Database::in_transaction(|tx| ...)`.
- **Done:** `Database::in_transaction` commits when the work succeeds and rolls back when it fails.
  `locked`, `try_locked`, the upsert and the flow insert use it.
- **Kept:** `manager/transactional.rs` opens its transaction by hand. It hands the transaction to
  the caller's handler and gets it back, which a scoped closure cannot express.

### 5.4 Libraries outside `adapters/` — [x]

- `telemetry/metrics.rs` uses the `metrics` crate: move it to `adapters/metrics_*.rs`.
- `host_metrics.rs` reads `/proc` and cgroups. That is environment, so it moves to `adapters/`.
- `rows.rs` moves to `db/rows.rs`, next to the driver that produces the rows.
- **Done:** `adapters/telemetry_metrics.rs`, `adapters/host_procfs.rs` (aliased
  `adapters::host`) and `db/rows.rs`.

### 5.5 Architecture test covers internal rules — [x]

- **Now:** `tests/architecture.rs` `CONFINED` lists the stale `chrono_tz` and misses `metrics`
  and `uuid`. It checks only external crates.
- **Replace with:**
  - fix the list;
  - add rules between our own modules: `domain` uses no crate module except the named ports;
    `plans` uses only `domain`; raw SQL runs only in `db/`.
  - Today's exceptions are listed explicitly and shrink as items land.
- **Done:** `tests/architecture.rs` now checks four rules. I confirmed each one fails on an
  injected violation.
  - **Confined libraries.** The list adds `metrics` and `uuid` and drops `chrono_tz`. The one
    exception is `uuid` in `domain/ids.rs`, because the public ids convert to and from `Uuid`.
    Fixed to pass: drifter's scratch name comes from `random::token()`, and the property test
    parses its id from text.
  - **Domain.** It names `crate::{Error, Payload, domain}` only. `domain/engines.rs` may also name
    `adapters` and `rt`. The signal tests' runtime attribute now goes through the seam.
  - **Plans.** They name `crate::{domain, plans}` only. This already held.
  - **Transactions.** `sql::{acquire, begin, commit, rolled_back}` run only in `db/` and
    `adapters/`. Drift detection now uses `Database::rolled_back`. The one exception is
    `manager/transactional.rs`, for the reason in 5.3.
  - **Raw scripts.** `execute_raw` stays callable outside `db/`. It is a method of the `Db` port,
    not a driver call, and every caller passes plan-built SQL; the only `format!` is in a test.

### 5.6 Group the crate root — [x] (internal paths only)

- `schema/`: contractor, migrations, drifter, bam.
- `maintenance/`: supervisor, vacuum, nurse, timekeeper, claim_timer, registrar, notifier.
- `work/`: worker, drain, spy. (`signal` went to `domain/` in 5.2.)
- `sync.rs` stays at the root as shared code. No catch-all `util/`: each helper lives next to its
  concept.
- Public paths (`admin`, `middleware`, re-exports in `lib.rs`) do not change.
- **Done:** 14 files moved. `lib.rs` re-exports from the new paths; CLAUDE.md's architecture map
  follows.

---

## 6. Functional style

### 6.1 Imperative loops — [x]

- `domain/vacuum.rs:153,232` are hand-written folds. Replace them with `max_by_key`, keeping the
  tie order and covering it with a test.
- `domain/recurrence.rs:62` allocates for each line. Use an iterator chain.
- Two hard-to-read combinator chains, `worker.rs:274` and `percentile()` in `queue_stats.rs:245`,
  should be named steps.
- **Done:**
  - `worst` and `XminHorizon::holder` use `rev().max_by_key`, which keeps the first of equal
    maxima. Two new tests pin that tie order.
  - `RecurrenceRule::parse` classifies each line with `Part::of` and collects into a `Result`. The
    RRULE check compares with `eq_ignore_ascii_case` instead of uppercasing each line. New tests
    cover the two refusals and a lowercase `rrule:`.
  - `percentile` finds its slot through `slot_holding`, a `scan` plus `find`, instead of a
    `try_fold` that used `Err` to mean "found".
  - The worker chain had already been simplified by the `Locked` helper (1.1).

### 6.2 `match` on `bool` — [x]

- About 60 sites use `match cond { true => .., false => .. }` to obey "no else".
- **Decide:** keep it, or allow `then` / `then_some` / `bool::then` and `if let ... else` for
  guards. Apply the decision in one sweep.
- **Decided (Tech Lead, 2026-12-15):** branch on a `bool` with `if`. All 70 sites were rewritten
  in one mechanical sweep, and CLAUDE.md now says so. Guard clauses stay the first choice;
  `if … else` is for picking a value.

### 6.4 Leave the function early — [x]

- **Decided (Tech Lead, 2026-12-15):** leave the function as early as possible.
- **Done:**
  - 17 tail `if … else` blocks whose one branch is an exit case (an error, empty, zero, `None` or
    `false`) became a guard clause with `return`, and the main path comes last.
  - 6 tail `if let` blocks wrapping several statements became `let … else { return | continue }`.
- **Kept:**
  - `if … else` where both branches are equivalent one-line values: `SchemaName`'s display, a
    sign, two messages, a bool mapped to an enum.
  - `if let` around a single statement.
  - The upsert's `let result = if …`, whose value is used afterwards.

### 6.3 Small things — [x]

- `invalid(&format!(..))` allocates twice.
- `warning.rs:93` has an eager `unwrap_or`.
- There are 4 `map_or_else` that read better as `if let`.
- **Done:**
  - The double allocation was only in `recurrence.rs`. `invalid` now takes `&dyn Display`.
  - The three message builders in `domain/vacuum.rs` and `span_name` use a `match` on the
    `Option`, with `Some` first.
- **Not done:** the `unwrap_or` in `warning.rs` only moves the `String` it already owns, so it is
  not eager work. Clippy (`unnecessary_lazy_evaluations`) rejects the closure.

---

## 7. Dead or over-exposed API

- [x] `JobFilter` is `pub` but not re-exported. Make it `pub(crate)`. Done: no public path
  reached it, so nothing breaks.
- [x] ~~`rows::count` should be private~~: it now has callers in `manager/fetch.rs` (3.3).
- [x] `JobSignal::token()` has been deprecated since 0.2, has no callers and exposes tokio-util.
  Remove it in 0.3. Done (breaking, in the CHANGELOG).
- [x] `JobId::FromStr::Err = uuid::Error` leaks uuid. Use our own error in 0.3. Done:
  `ParseIdError`, shared by every id type (breaking, in the CHANGELOG).
- [x] Review whether `add_bins` belongs in the public surface. Kept: upstream exports `addBins`
  and `percentile` from `index.ts`, so it is parity API.

---

## Not doing

- Clippy pedantic/nursery bulk lints: `must_use` ×285, redundant `pub(crate)` ×273,
  `const fn` ×254, `Self` ×147, `# Errors` docs ×147. They are noise next to the items above.
  Revisit `# Errors` on public items only.
- A rename of `adapters/` to `infra/`, or a new `ports/` folder: churn without a rule behind it.

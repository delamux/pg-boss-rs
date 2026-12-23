# Benchmarks

Two comparisons with pg-boss on Node.js, each running the same work on both sides:

- **The queue**: the same operations against the same database, where PostgreSQL does most of
  the work.
- **The schedule engine**: the next occurrences of common cron and RRULE expressions, pure CPU,
  no database.

## The queue

| Benchmark | Measures |
|---|---|
| `queue/send` | One `send`, round trip included. |
| `queue/insert_100` | One `insert` of 100 jobs. |
| `queue/fetch_and_complete` | Fetch one job, then complete it. |
| `worker/work_1000_jobs` | Clear the queue, insert 1,000 jobs, work them with `batch_size` 50 and `local_concurrency` 4, and drain. |

`benches/compare.rs` and `benches/node/bench.mjs` run them one for one: the same iteration counts
(300, 100, 300 and 5), one warm-up pass, the same 400-job prefill before fetching, a pool of 20
connections, and so the same number of jobs in the table when each operation runs.

```bash
docker compose up -d
cargo bench --bench compare                          # Rust
cd benches/node && npm install && npm run bench      # Node.js, pg-boss 12.42.0 from npm
```

`cargo bench --bench queue` measures the same operations with criterion, for tracking pg-boss-rs
against itself. Criterion repeats an operation for a fixed time rather than a fixed count, so it
leaves a far larger job table behind (around 280,000 jobs after `insert_100`) and its numbers are
not comparable with the Node.js script.

### Results

Three alternating rounds (Node.js, Rust, Node.js, Rust...) on one machine, each started with the
load average below 1.5: Linux, 12 cores, PostgreSQL 18.4 in Docker on a local SSD, rustc 1.100.1
(release), Node.js 24.17 with pg-boss 12.42.0. Median of the three rounds, with the range in
brackets.

| Benchmark | pg-boss-rs | pg-boss (Node.js) |
|---|---|---|
| `send` | **1.27 ms** (1.16–1.31) | 1.55 ms (1.41–1.64) |
| `insert_100` | **3.33 ms** (3.17–3.39) → ~30,000 jobs/s | 3.64 ms (3.53–4.25) → ~27,500 jobs/s |
| `fetch_and_complete` | **2.57 ms** (2.37–2.74) | 2.95 ms (2.90–5.51) |
| `work_1000_jobs` | **66 ms** (61–66) → ~15,100 jobs/s | 69 ms (67–71) → ~14,600 jobs/s |

How to read them:

- Both libraries run the same SQL against the same tables, and every operation ends in a commit
  that waits for the disk. The database dominates, so the two land in the same range.
- pg-boss-rs is ahead on every operation: by roughly 10–20 % on single-job round trips and batch
  inserts, and by a few percent on the worker, where the database's share is largest.
- The ranges overlap on the worker, and one Node.js round of `fetch_and_complete` took twice its
  median. Read the table as "on par, with a modest edge for Rust", not as precise speedups, and
  measure on your own hardware before relying on it.

## The schedule engine

The next five occurrences of each expression in `Europe/Madrid`, the work the cron pass does for
every schedule and `preview_schedule` does for a caller. pg-boss-rs reads cron with croner and
RRULEs with rrule; pg-boss reads cron with cron-parser and RRULEs with rrule-temporal.

```bash
cargo bench --bench schedule                                 # Rust (criterion)
cd benches/node && npm install && npm run bench:schedule     # Node.js
```

Same machine and method as the queue: three alternating rounds, median, range in brackets.

| Expression | pg-boss-rs | pg-boss (Node.js) | |
|---|---|---|---|
| `0 9 * * 1-5` (cron) | **4.1 µs** (4.1–4.6) | 716 µs (705–738) | ~170× |
| `FREQ=DAILY;BYHOUR=9` | **17.4 µs** (17.4–17.5) | 47.3 µs (47.3–48.4) | ~2.7× |
| `FREQ=WEEKLY;BYDAY=MO,TU,WE,TH,FR;BYHOUR=9` | **19.6 µs** (19.6–19.8) | 51.7 µs (51.3–52.1) | ~2.6× |
| `FREQ=HOURLY` | **14.1 µs** (14.0–14.1) | 292 µs (260–315) | ~21× |
| `FREQ=HOURLY;INTERVAL=2` | **15.1 µs** (15.0–15.2) | 38.3 µs (35.2–48.0) | ~2.5× |
| `FREQ=MINUTELY;INTERVAL=15` | **15.1 µs** (14.9–15.2) | 36.0 µs (31.5–37.7) | ~2.4× |
| `FREQ=MINUTELY;INTERVAL=45;BYHOUR=9,10` | **32.8 µs** (32.7–33.7) | 259 µs (249–285) | ~7.9× |
| `FREQ=MONTHLY;BYMONTHDAY=31` | **19.4 µs** (18.9–19.7) | 44.6 µs (44.3–44.8) | ~2.3× |
| `DTSTART` in 2020, `FREQ=DAILY` | **12.7 µs** (12.5–12.8) | 37.7 µs (34.9–38.0) | ~3.0× |

How to read them:

- The engine is two to over a hundred times faster, but it is not what limits a schedule: even
  the slowest expression on Node.js takes under a millisecond, while the database statements of
  the same cron pass take milliseconds. A hundred schedules cost pg-boss-rs about 2 ms of CPU a
  pass and pg-boss up to about 70 ms.
- The gap matters where many expressions are evaluated at once: previews of long ranges, and
  many schedules on one instance.

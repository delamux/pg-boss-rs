# Benchmarks

Two benchmark suites run the same operations against the same database, one through
pg-boss-rs and one through pg-boss on Node.js:

| Benchmark | Measures |
|---|---|
| `queue/send` | One `send`, round trip included. |
| `queue/insert_100` | One `insert` of 100 jobs. |
| `queue/fetch_and_complete` | Fetch one job, then complete it. |
| `worker/work_1000_jobs` | Insert 1,000 jobs, work them with `batch_size` 50 and `local_concurrency` 4, and drain. |

## Running them

```bash
docker compose up -d

# Rust (criterion)
cargo bench --bench queue

# Node.js (pg-boss 12.42.0 from npm)
cd benches/node && npm install && npm run bench
```

Run them on a quiet machine, one after the other: they share the database, and both are
sensitive to anything else using the CPU or the disk.

## Results

Three alternating rounds (Rust, Node.js, Rust, Node.js…) on one machine with the load average
below 1.5: Linux, 12 cores, PostgreSQL 18 in Docker on a local SSD, rustc 1.100.1 (release),
Node.js 24.17 with pg-boss 12.42.0. Median of the three rounds, with the range in brackets.

| Benchmark | pg-boss-rs | pg-boss (Node.js) |
|---|---|---|
| `send` | **1.76 ms** (1.55–2.66) | 2.93 ms (2.08–3.62) |
| `insert_100` | 4.21 ms (4.12–4.93) → ~23,700 jobs/s | **4.01 ms** (3.54–4.89) → ~25,000 jobs/s |
| `fetch_and_complete` | **4.56 ms** (3.72–5.44) | 5.72 ms (3.80–7.04) |
| `work_1000_jobs` | **85 ms** (62–90) → ~11,800 jobs/s | 100 ms (68–129) → ~10,000 jobs/s |

How to read them:

- Both libraries run the same SQL against the same tables, and every operation ends in a commit
  that waits for the disk. The database dominates, so the two land in the same range.
- pg-boss-rs is ahead on the single-job round trips and on the worker, by roughly 15–40 %;
  batch insert is a tie within noise.
- The spread between rounds is as large as the gap between libraries. Treat the table as "on
  par, with a modest edge for Rust", not as precise speedups, and measure on your own hardware
  before relying on it.

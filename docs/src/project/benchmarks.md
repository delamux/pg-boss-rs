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

Results on a quiet machine will be published here. Early runs on a loaded machine put both
libraries in the same range (around 1–2 ms per send, 20–30k jobs/s for batch inserts), which is
what you would expect: each operation is one SQL statement, and the database does the work.

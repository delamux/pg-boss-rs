# Maintenance and warnings

## The supervisor

With `supervise(true)` (the default), one client at a time runs maintenance every
`supervise_interval`:

- fails active jobs past their expiration or heartbeat, and retries them when they can be;
- expires waiting jobs past their retention;
- removes finished jobs past `delete_after`, and `job_dependency` rows whose jobs are gone;
- counts every queue (cached on the `queue` row, every `monitor_interval`), and with
  `persist_queue_stats` records the counts;
- checks index bloat and, unless disabled, rebuilds bloated job indexes concurrently;
- raises warnings.

Run a pass on demand:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use pg_boss::SuperviseOptions;

boss.supervise().await?;                                    // everything, now
boss.supervise_with(SuperviseOptions::builder()
    .queue("emails")                                        // one queue
    .no_reindex()                                           // detect bloat, do not rebuild
    .build()?).await?;
# Ok(())
# }
```

## Warnings

Warnings arrive as [`Event::Warning`](observability.md) and, with `persist_warnings(true)`, are
stored and readable with `warnings(WarningsQuery)`.

| Kind | Raised when |
|---|---|
| `slow_query` | A maintenance statement took longer than `warning_slow_query`. |
| `queue_backlog` | A queue holds more waiting jobs than its `warning_queue_size`. |
| `queue_paused` | A paused queue has jobs waiting. |
| `index_bloat` | A job index has grown well past its live size. |
| `xmin_horizon` | The database's xmin horizon is held back, so vacuum cannot clean up. |
| `autovacuum_disabled` | Autovacuum is off for a pg-boss table. |
| `monitor_backoff` | Queue counting backed off to let vacuum catch up. |
| `clock_skew` | The database clock and this host disagree. |
| `invalid_schedule` | A stored schedule cannot be parsed. |
| `transactional_pool_headroom` | Transactional workers may exhaust the pool. |
| `transaction_timeout_probe` | The transaction timeout setting could not be read. |
| `handler_overrun` | A handler outlived its jobs' expiry. |
| `listen_notify_unavailable` | LISTEN could not be established; workers poll meanwhile. |
| `start_retry` | `start` failed and is trying again. |
| `schema_newer` | The database holds a newer pg-boss schema than this crate. |

## Indexes and drift

| Method | Does |
|---|---|
| `reindex(ReindexOptions)` | Runs one index maintenance pass now; `force(true)` rebuilds every job index. |
| `reindex_commands()`, `reindex_commands_with(options)` | The `REINDEX … CONCURRENTLY` statements, for an operator to run elsewhere. |
| `detect_schema_drift()` | Compares the schema with the shape pg-boss expects. |

`ReindexOptions` thresholds: `min_pages` (128), `max_entries_per_page` (5), `min_size_ratio` (4),
`max_index_bytes` (2 GiB).

## Instance registry

With `register_instance(true)`, each client heartbeats a row in `instance` with its name, its
workers (queue, batch size, concurrency, options), process metrics read from `/proc` and cgroups
(CPU, CPU limit, throttling, RSS, memory limit), its configuration and how many crash restarts
it went through. Read it with `instances(InstancesQuery)`.

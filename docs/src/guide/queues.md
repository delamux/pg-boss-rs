# Queues

Queues must exist before jobs are sent to them.

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use std::time::Duration;
use pg_boss::{Backoff, QueueOptions, QueuePolicy};

let options = QueueOptions::builder()
    .policy(QueuePolicy::Standard)
    .retry_limit(5)
    .retry_delay(Duration::from_secs(10))
    .backoff(Backoff::Exponential { max_delay: Some(Duration::from_secs(600)) })
    .expire_in(Duration::from_secs(300))
    .retention(Duration::from_secs(14 * 24 * 3600))
    .delete_after(Duration::from_secs(7 * 24 * 3600))
    .dead_letter("emails_dlq")
    .notify(true)              // wake workers through LISTEN/NOTIFY
    .warning_queue_size(1_000) // warn when more jobs than this are waiting
    .build()?;
boss.create_queue("emails", options).await?;
# Ok(())
# }
```

`create_queue` does nothing when the queue already exists. Names may contain ASCII letters and
digits plus `_`, `.`, `-` and `/`.

Every job inherits the queue's defaults; [send options](sending.md) override them per job.

## Policies

| Policy | Rule |
|---|---|
| `Standard` | No limits. |
| `Short` | At most one *queued* job per singleton key. |
| `Singleton` | At most one *active* job per singleton key. |
| `Stately` | At most one job per state per singleton key, up to active. |
| `Exclusive` | At most one queued or active job per singleton key. |
| `KeyStrictFifo` | Jobs with the same singleton key run one at a time, in order. Every job needs a key. |

Policies are enforced by unique indexes, so they hold across processes and languages.

## Partitions

`partition(true)` gives the queue its own table partition. Useful for very busy queues: their
indexes stay small, and `delete_all_jobs` can truncate instead of deleting row by row.

## Managing queues

| Method | Does |
|---|---|
| `find_queue(name)`, `queues()`, `queues_named(names)`, `queues_page(page)` | Read queues with their cached counts. |
| `update_queue(name, UpdateQueueOptions)` | Change defaults; `clear_dead_letter()` and `clear_heartbeat()` unset them. |
| `pause_queue(name)`, `resume_queue(name)` | A paused queue keeps accepting jobs, but workers do not fetch them. |
| `delete_queued_jobs(name)` | Removes waiting jobs. |
| `delete_stored_jobs(name)` | Removes finished jobs. |
| `delete_all_jobs(name)` | Removes every job; returns `None` when a partition was truncated. |
| `delete_every_job()` | Truncates the shared job table. |
| `delete_queue(name)` | Removes the queue and its jobs. |

## Statistics

`queue_stats(name, QueueStatsOptions)` returns counts per state. With
`persist_queue_stats(true)` on the client, the supervisor also records history, which you can
read raw or bucketed with latency percentiles (fractional ones such as 99.9 are accepted).
`Queue::deltas()` exposes the created, completed and failed counts and the wait and run time
bins of the last counted window.

# Concurrency, groups and rate limits

## Local concurrency and batches

`local_concurrency(n)` starts `n` fetch loops for one `work` call; `batch_size(m)` lets each
fetch up to `m` jobs. A process therefore runs at most `n × m` jobs of that queue at once.
Across processes, the database hands each job to exactly one worker.

## Group concurrency

Jobs can belong to a group, such as a tenant or a customer:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
# let data = json!({ "report": 7 });
use pg_boss::{GroupConcurrency, JobGroup};

boss.send_with("exports", data, SendOptions::builder().group(JobGroup::with_tier("tenant-7", "free")).build()?).await?;
# Ok(())
# }
```

Workers can then cap how many jobs of one group are active:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use std::collections::BTreeMap;

// Database-wide: at most 2 active jobs per group, 10 for the "pro" tier.
let limits = GroupConcurrency::with_tiers(2, BTreeMap::from([("pro".to_string(), 10)]))?;
let options = WorkOptions::builder().group_concurrency(limits).build()?;

// Per process: at most 1 job per group in this worker's hands.
let options = WorkOptions::builder()
    .local_group_concurrency(GroupConcurrency::new(1)?)
    .build()?;
# Ok(())
# }
```

- `group_concurrency` is enforced by the fetch statement for every worker in the database.
  After claiming, the count is checked again; jobs over the limit go back to the queue, so two
  workers racing cannot exceed it.
- With a large backlog dominated by a few full groups, the fetch looks past them (a bounded
  window, then hopping group by group) so that other groups are not starved.
- `local_group_concurrency` only counts this process's jobs, without extra queries.

## Rate limit

`rate_limit` caps how many jobs a worker starts per period, for example to respect a third-party
API quota:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use pg_boss::RateLimit;

let options = WorkOptions::builder()
    .batch_size(10)
    .local_concurrency(4)
    .rate_limit(RateLimit::new(100, Duration::from_secs(60))?) // 100 jobs a minute
    .build()?;
# Ok(())
# }
```

It is a token bucket shared by the loops of one `work` call: it starts full, refills evenly over
the period, and a fetch never asks for more jobs than there are tokens. Tokens of jobs a fetch
did not get are returned.

The limit is **per worker**: two workers, or two processes, with the same limit start up to
twice as many jobs. For a global limit, run the queue in one worker, or use a `Singleton`
queue policy.

## Circuit breaker

[`Unavailable`](workers.md#unavailable-services) keeps a job's retries while a service is down,
but each job still calls the service when its turn comes: ten thousand waiting emails make ten
thousand calls to a mail provider that is down, and as many writes to the database. A circuit
breaker stops the worker from fetching instead:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use pg_boss::CircuitBreaker;

let options = WorkOptions::builder()
    .circuit_breaker(CircuitBreaker::new(5, Duration::from_secs(60))?) // 5 in a row, probe every minute
    .build()?;
# Ok(())
# }
```

```text
  CLOSED    fetches as usual, counting Unavailable batches in a row
     |  5 in a row
     v
  OPEN      fetches nothing; the queue's jobs wait untouched
     |  60 seconds later
     v
  PROBING   lets one job through
     |-- it does not fail with Unavailable --> CLOSED
     +-- it fails with Unavailable ----------> OPEN for another 60 seconds
```

- Only `Unavailable` counts. A completed batch, an ordinary error or a `Permanent` one starts the
  count again, so a run of bad payloads never stops the queue.
- It is off by default, and **per worker**, like the rate limit: shared by the loops of one
  `work` call, kept in memory, and started closed. Two processes each have their own, and no
  table or migration is involved.
- While it is open the jobs sit in the queue, so a backlog grows. `Event::CircuitOpened` and
  `Event::CircuitClosed` say when it opens and closes, and a warning is logged, so a stopped
  worker is not mistaken for a stuck one (see [Events](../operations/observability.md#events)).

This is a pg-boss-rs addition: pg-boss on Node.js has no circuit breaker.

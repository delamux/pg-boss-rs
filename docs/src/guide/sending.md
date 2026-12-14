# Sending jobs

## `send`

```rust
use pg_boss::SendOptions;
use serde_json::json;

let id: Option<Uuid> = boss
    .send("emails", json!({ "to": "ana@example.com" }), SendOptions::default())
    .await?;
```

The payload is any `serde_json::Value`, or `None` for no data. The result is `None` when the
job was refused: a singleton key already taken, a throttle slot already used, or a queue policy
that allows no more jobs for that key.

For serde types use [`send_typed`](typed.md).

## Send options

Every option overrides the queue default for this job only.

```rust
use std::time::Duration;
use pg_boss::{Backoff, JobGroup, SendOptions, StartAfter};

let options = SendOptions::builder()
    .priority(10)                                   // higher runs first
    .start_after(StartAfter::Delay(Duration::from_secs(60)))
    .singleton_key("user-42")                       // used by queue policies
    .retry_limit(3)
    .retry_delay(Duration::from_secs(5))
    .backoff(Backoff::Exponential { max_delay: None })
    .expire_in(Duration::from_secs(120))
    .retention(Duration::from_secs(3600))
    .delete_after(Duration::from_secs(86_400))
    .heartbeat(Duration::from_secs(30))             // must be touched this often while active
    .dead_letter("emails_dlq")
    .group(JobGroup::with_tier("tenant-7", "free")) // see group concurrency
    .build()?;
```

`id(Uuid)` sets the job id yourself, which makes sends idempotent: a second send with the same
id is refused.

## Delayed jobs

```rust
use chrono::{Duration as Days, Utc};

boss.send_after("reports", None, SendOptions::default(),
    StartAfter::At(Utc::now() + Days::hours(1))).await?;
```

`StartAfter::Delay` is measured by the database clock, so hosts with a skewed clock still agree.

## Throttling and debouncing

```rust
// At most one job per minute (per key, if given). Extra sends return None.
boss.send_throttled("sync", None, SendOptions::default(), Duration::from_secs(60), Some("acct-1")).await?;

// Same, but a refused send is queued for the next slot instead of dropped.
boss.send_debounced("sync", None, SendOptions::default(), Duration::from_secs(60), Some("acct-1")).await?;
```

The same is available on `SendOptions` with `singleton(slot)` and `singleton_next_slot(slot)`.

## Many jobs at once

`insert` sends many jobs in one statement and returns the ids that were created:

```rust
let jobs = (0..1_000).map(|n| (Some(json!({ "n": n })), SendOptions::default()));
let ids = boss.insert("numbers", jobs).await?;
```

## Sending inside your transaction

To send in the same transaction as a business write, use a [transactional
worker](transactional.md) or the queue's SQL directly. A scoped API taking your own connection
(`boss.on(&mut tx)`) is in progress; see the [roadmap](../project/roadmap.md).

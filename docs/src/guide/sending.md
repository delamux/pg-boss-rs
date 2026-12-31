# Sending jobs

## `send`

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use pg_boss::JobId;
use serde_json::json;

let id: Option<JobId> = boss
    .send("emails", json!({ "to": "ana@example.com" }))
    .await?;
# Ok(())
# }
```

The payload is any `Payload` (an alias of `serde_json::Value`), or `None` for no data. The result is `None` when the
job was refused: a singleton key already taken, a throttle slot already used, or a queue policy
that allows no more jobs for that key.

For serde types use [`send_typed`](typed.md).

## Send options

`send` uses the queue's defaults; `send_with` takes `SendOptions`, and every option overrides
the queue default for this job only. The same pair exists for `publish` / `publish_with`,
`schedule` / `schedule_with` and `send_typed` / `send_typed_with`.

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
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
boss.send_with("emails", json!({ "to": "ana@example.com" }), options).await?;
# Ok(())
# }
```

`id(JobId)` sets the job id yourself, which makes sends idempotent: a second send with the same
id is refused.

## Delayed jobs

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use std::time::Duration;
use pg_boss::Timestamp;

let in_an_hour = Timestamp::now().saturating_add(Duration::from_secs(3600));
let options = SendOptions::builder()
    .start_after(StartAfter::At(in_an_hour))
    .build()?;
boss.send_with("reports", None, options).await?;
# Ok(())
# }
```

`StartAfter::Delay` is measured by the database clock, so hosts with a skewed clock still agree.

## Throttling and debouncing

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
// At most one job per minute for this key. Extra sends return None.
let throttled = SendOptions::builder()
    .throttle(Duration::from_secs(60))
    .singleton_key("acct-1")
    .build()?;
boss.send_with("sync", None, throttled).await?;

// Same, but a refused send is queued for the next slot instead of dropped.
let debounced = SendOptions::builder()
    .debounce(Duration::from_secs(60))
    .singleton_key("acct-1")
    .build()?;
boss.send_with("sync", None, debounced).await?;
# Ok(())
# }
```

Without `singleton_key`, the slot is shared by every job of the queue.

## Many jobs at once

`insert` sends many jobs in one statement and returns the ids that were created:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
let jobs = (0..1_000).map(|n| (Some(json!({ "n": n })), SendOptions::default()));
let ids = boss.insert("numbers", jobs).await?;
# Ok(())
# }
```

## Sending inside your transaction

`boss.on(&mut conn)` binds the client to a connection you hold, typically an open sqlx
transaction. The returned `Scoped` handle runs its statements on that connection, so the job
exists only if your transaction commits:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
# let pool = sqlx::PgPool::connect_lazy("postgres://localhost/app")?;
# let order_id = 7_i64;
let mut tx = pool.begin().await?;
sqlx::query("INSERT INTO orders (id) VALUES ($1)").bind(order_id).execute(&mut *tx).await?;
boss.on(&mut tx)
    .send("emails", json!({ "order": order_id }))
    .await?;
tx.commit().await?; // the order and its email job land together, or neither does
# Ok(())
# }
```

`Scoped` offers `send`, `insert`, `publish`, `fetch`, `complete`, `complete_with`, `fail`,
`cancel`, `delete_job`, `resume`, `retry`, `restore`, `touch`, `update`, `upsert`, `flow`,
`schedule`, `unschedule`, `find_job`, `dependencies` and `dependents`, with the same
arguments as on `PgBoss`.

Inside your transaction, as in pg-boss's `db` option:

- no transaction of its own is opened, and `upsert` does not retry serialization failures;
- local workers are not woken, since nothing is committed yet; the PostgreSQL `NOTIFY` is
  delivered at commit;
- the queue cache reads through the pool, so a queue created in the same transaction is not
  visible to `Scoped` until it commits.

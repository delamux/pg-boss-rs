# Workers

A worker is a background loop that fetches jobs from a queue and hands them to your handler.

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn send_email(_: &Value) -> Result<(), std::io::Error> { Ok(()) }
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use pg_boss::{HandlerError, WorkOptions};
use serde_json::Value;

let worker_id = boss
    .work("emails", WorkOptions::default(), |jobs| async move {
        for job in &jobs {
            send_email(job.data()).await?;
        }
        Ok::<Value, HandlerError>(Value::Null)
    })
    .await?;
# Ok(())
# }
```

- The handler gets a `Vec<Job>` (a batch, of one job by default).
- `Ok(value)` completes every job of the batch; a single job stores `value` as its output.
- `Err(_)`, a panic, or running past the jobs' `expire_in` fails them; they retry while they
  have retries left.
- `HandlerError` is `Box<dyn Error + Send + Sync>`, so `?` works with most errors.

## Permanent errors

Some failures will not go away on a retry: a malformed payload, a declined card, a deleted
account. Wrap the error in `Permanent` and the jobs fail for good, skipping the retries they have
left, and move to their dead letter queue if they have one:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# #[derive(serde::Deserialize)]
# struct Charge { cents: u64 }
# #[derive(Debug)]
# enum GatewayError { Declined(String), Down }
# impl std::fmt::Display for GatewayError {
#     fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{self:?}") }
# }
# impl std::error::Error for GatewayError {}
# struct Gateway;
# impl Gateway {
#     async fn charge(&self, _: &Charge) -> Result<(), GatewayError> { Ok(()) }
# }
# #[allow(non_upper_case_globals)]
# static gateway: Gateway = Gateway;
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use pg_boss::Permanent;

boss.work("charges", WorkOptions::default(), |jobs| async move {
    let charge: Charge = jobs[0].data_as()?;               // retried if it fails
    gateway.charge(&charge).await.map_err(|error| match error {
        GatewayError::Declined(reason) => Permanent::new(reason).into(),
        other => HandlerError::from(other),                 // retried
    })?;
    Ok::<_, HandlerError>(Value::Null)
})
.await?;
# Ok(())
# }
```

`Permanent` is found anywhere in the error's `source()` chain, so an error that wraps it stays
permanent. The output stores the wrapped error's message, as for any failure. Typed workers
behave the same; a per-job handler can return `JobResult::dead_letter` for the same effect on a
single job.

## Unavailable services

Other failures are not the job's fault: the mail provider is down, the API has run out of credit,
the service answers "too many requests". Retrying will work, once the service is back, and
spending the job's retries on it only sends good jobs to their dead letter queue. Wrap the error
in `Unavailable` and the jobs go back to their queue **without spending a retry**:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# #[derive(serde::Deserialize)]
# struct Email { to: String }
# struct Status(u16);
# impl Status { fn as_u16(&self) -> u16 { self.0 } }
# struct Response;
# impl Response { fn status(&self) -> Status { Status(200) } }
# struct Mailer;
# impl Mailer {
#     async fn send(&self, _: &Email) -> Result<Response, std::io::Error> { Ok(Response) }
# }
# #[allow(non_upper_case_globals)]
# static mailer: Mailer = Mailer;
# fn retry_after_header(_: &Response) -> Duration { Duration::from_secs(30) }
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use pg_boss::{Permanent, Unavailable};

boss.work("emails", WorkOptions::default(), |jobs| async move {
    let email: Email = jobs[0].data_as()?;
    let response = mailer.send(&email).await?;              // a network error: retried
    match response.status().as_u16() {
        200..=299 => Ok::<_, HandlerError>(Value::Null),
        429 => Err(Unavailable::new("rate limited")
            .retry_after(retry_after_header(&response))     // wait as long as the service asks
            .into()),
        402 | 502 | 503 | 504 => Err(Unavailable::new("mailer unavailable").into()),
        400 | 422 => Err(Permanent::new("rejected address").into()),
        status => Err(format!("mailer answered {status}").into()),  // retried
    }
})
.await?;
# Ok(())
# }
```

- The jobs run again after `retry_after`, or the queue's `retry_delay` and backoff when the error
  does not give one.
- They still expire. Waiting does not move a job's expiry: it is dropped once its `retention`
  (14 days by default, set per queue, per job with `SendOptions::retention` or later with
  `JobUpdate::retention`) has passed since it was sent, however many times it waited.
- The status codes are yours to choose: the queue cannot see HTTP, and each provider means
  something different by them. The mapping above is a common starting point.
- `Unavailable` is found anywhere in the error's `source()` chain. A `Permanent` in the same chain
  wins: a job that is wrong does not get better by waiting.
- Typed and blocking workers behave the same. A typed worker postpones the jobs it handed to the
  handler; payloads that failed to deserialize fail, spending a retry, because waiting does not
  fix them.
- A per-job handler postpones single jobs with `JobResult::postponed(id, output, retry_after)`
  (see [Handlers](handlers.md)).
- A retried send can deliver twice when the first attempt reached the service but its answer was
  lost. Pass the job id as the provider's idempotency key, if it takes one (see
  [Delivery: at least once](../getting-started/how-it-works.md#delivery-at-least-once)).

This is a pg-boss-rs addition: pg-boss on Node.js has no counterpart, and its workers spend a
retry on every error. A job a Rust worker postponed is an ordinary waiting job in the database,
so Node workers fetch it without counting an attempt; but on a queue worked by both, only the Rust
workers postpone instead of spending retries.

## CPU-bound handlers

An async handler that crunches numbers for seconds holds an async worker thread all that time,
and with it every other task scheduled there. `work_blocking` takes a **synchronous** handler and
runs each batch on the runtime's blocking pool instead:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# fn render(_: &Value) -> Result<Vec<u8>, std::io::Error> { Ok(Vec::new()) }
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
# let thumbnails = boss.queue::<Value>("thumbnails")?;
boss.work_blocking("thumbnails", WorkOptions::default(), |jobs| {
    let image = render(jobs[0].data())?; // plain, blocking code
    Ok::<Value, HandlerError>(json!({ "bytes": image.len() }))
})
.await?;

// with a typed queue
thumbnails.work_blocking(WorkOptions::default(), |jobs| {
    Ok::<_, HandlerError>(render(jobs[0].data())?.len())
})
.await?;
# Ok(())
# }
```

Results, errors, `Permanent` errors and panics are handled as for async handlers, and
`local_concurrency` sets how many batches run at once. A blocking handler cannot be interrupted:
when a batch outlives its expiration its jobs fail as usual, but the handler keeps running until
it returns, so check `job.signal().is_cancelled()` in long loops to stop early.

## Work options

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
let options = WorkOptions::builder()
    .batch_size(50)                         // jobs per fetch and per handler call
    .local_concurrency(4)                   // parallel loops in this process
    .polling_interval(Duration::from_secs(2))
    .notify_polling_interval(Duration::from_secs(30))
    .burst_when_batch_full(true)            // fetch again at once after a full batch
    .burst_when_ready_exceeds(1_000)        // ... or while the backlog is this large
    .min_priority(0)
    .max_priority(100)
    .heartbeat_refresh(Duration::from_secs(10))
    .build()?;
# Ok(())
# }
```

| Option | Default | Meaning |
|---|---|---|
| `batch_size` | 1 | Jobs per fetch. |
| `local_concurrency` | 1 | Fetch loops this `work` call starts. |
| `polling_interval` | 2 s (min 500 ms) | Sleep between empty fetches. |
| `notify_polling_interval` | 30 s | Sleep when LISTEN/NOTIFY is active for the queue. |
| `burst_when_batch_full` | false | Skip the sleep after a full batch. |
| `burst_when_ready_exceeds` | none | Skip the sleep while more jobs than this are ready. |
| `min_priority`, `max_priority` | none | Only fetch jobs in this priority range. |
| `group_concurrency`, `local_group_concurrency` | none | See [Concurrency](concurrency.md). |
| `rate_limit` | none | See [Concurrency](concurrency.md). |
| `heartbeat_refresh` | half the heartbeat | How often active jobs with a heartbeat are touched. |
| `transaction_timeout` | none | For [transactional workers](transactional.md). |

## Variants

| Method | Handler gets | Handler returns |
|---|---|---|
| `work` | `Vec<Job>` | `Result<Value, HandlerError>` |
| `work_per_job` | `Vec<Job>` | `Result<Vec<JobResult>, HandlerError>`, one outcome per job |
| `work_detailed` | `Vec<JobDetails>` (every stored field) | `Result<Value, HandlerError>` |
| `boss.queue::<T>(name)?.work` | `Vec<TypedJob<T>>` | `Result<R: Serialize, HandlerError>` |
| `work_transactional` | `Vec<Job>`, `JobTransaction` | `Result<(JobTransaction, Value), HandlerError>` |
| `work_blocking` | `Vec<Job>`, on a blocking thread | `Result<Value, HandlerError>`, from a synchronous handler |

See [Handlers](handlers.md) for the details of each.

They are separate methods on purpose, the way tokio has `spawn` and `spawn_blocking`. One `work`
taking any of these handlers would need a `Handler` trait implemented for each shape, and a closure
matching several impls loses its type inference: every handler would need its argument types
written out, and a mistake would show as a trait-bound error instead of a plain type mismatch.

## Stopping workers

| Method | Stops |
|---|---|
| `off_work(name)` | Every worker of the queue, waiting for their current batches. |
| `off_work_with(name, OffWorkOptions::default().worker(id).no_wait())` | One `work` call or one loop; `no_wait()` returns at once. |
| `off_work_by_id(id)` | The `work` call with this `WorkerId` (what `work` returned). |
| `stop()` | Everything; see [Start, stop and drain](lifecycle.md). |

`notify_worker(name)` and `notify_worker_by_id(id)` wake sleeping workers to fetch right away.

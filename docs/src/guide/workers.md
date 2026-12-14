# Workers

A worker is a background loop that fetches jobs from a queue and hands them to your handler.

```rust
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
```

- The handler gets a `Vec<Job>` (a batch, of one job by default).
- `Ok(value)` completes every job of the batch; a single job stores `value` as its output.
- `Err(_)`, a panic, or running past the jobs' `expire_in` fails them; they retry while they
  have retries left.
- `HandlerError` is `Box<dyn Error + Send + Sync>`, so `?` works with most errors.

## Work options

```rust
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
| `work_typed` | `Vec<TypedJob<T>>` | `Result<R: Serialize, HandlerError>` |
| `work_transactional` | `Vec<Job>`, `JobTransaction` | `Result<(JobTransaction, Value), HandlerError>` |

See [Handlers](handlers.md) for the details of each.

## Stopping workers

| Method | Stops |
|---|---|
| `off_work(name)` | Every worker of the queue, waiting for their current batches. |
| `off_work_with(name, OffWorkOptions { id, wait })` | One `work` call or one loop; `wait: false` returns at once. |
| `off_work_by_id(id)` | The `work` call with this `WorkerId` (what `work` returned). |
| `stop()` | Everything; see [Start, stop and drain](lifecycle.md). |

`notify_worker(name)` and `notify_worker_by_id(id)` wake sleeping workers to fetch right away.

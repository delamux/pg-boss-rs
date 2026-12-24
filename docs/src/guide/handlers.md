# Handlers

## Batch handlers: `work`

The whole batch shares one outcome: `Ok` completes all jobs, `Err` fails all of them.

```rust
boss.work("thumbnails", WorkOptions::builder().batch_size(20).build()?, |jobs| async move {
    let ids: Vec<_> = jobs.iter().map(|job| job.id()).collect();
    render_all(&ids).await?;
    Ok::<Value, HandlerError>(json!({ "rendered": ids.len() }))
})
.await?;
```

## One outcome per job: `work_per_job`

```rust
use pg_boss::JobResult;

boss.work_per_job("payments", options, |jobs| async move {
    let mut results = Vec::with_capacity(jobs.len());
    for job in jobs {
        results.push(match charge(job.data()).await {
            Ok(receipt) => JobResult::completed(job.id(), json!({ "receipt": receipt })),
            Err(Declined) => JobResult::dead_letter(job.id(), json!({ "reason": "declined" })),
            Err(_) => JobResult::failed(job.id(), None),
        });
    }
    Ok::<_, HandlerError>(results)
})
.await?;
```

- `completed` completes the job with an optional output.
- `failed` fails it; it retries while it has retries left.
- `dead_letter` fails it for good and copies it to its dead letter queue, whatever retries are left.
- `postponed` puts it back to wait for a service without spending a retry, for `retry_after` or
  the queue's retry delay, like an [`Unavailable`](workers.md#unavailable-services) error does for a
  whole batch. A pg-boss-rs addition.
- Jobs the handler leaves out of the list fail.

## Every field: `work_detailed`

`work_detailed` passes `JobDetails` instead of `Job`: state, priority, retry settings, singleton
key, timestamps, dead letter, output and the flow fields (`blocked`, `blocking`,
`pending_dependencies`).

## What a `Job` carries

| Method | Returns |
|---|---|
| `id()` | The job id. |
| `name()` | Its queue. |
| `data()` | The payload (`Value::Null` when none). |
| `data_as::<T>()` | The payload deserialized. |
| `retry_count()` | How many times it was retried. |
| `expire_in()` | How long it may stay active. |
| `heartbeat()` | Its heartbeat interval, if any. |
| `group_id()`, `group_tier()` | Its group. |
| `signal()` | Its [cancellation signal](cancellation.md). |
| `attempt()` | Its `JobAttempt` (id + retry count) for [fenced commands](commands.md). |

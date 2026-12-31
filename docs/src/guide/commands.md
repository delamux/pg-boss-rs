# Job commands and fencing

Workers settle their jobs themselves. These commands are for everything else: admin tools,
jobs fetched by hand, external callbacks.

| Command | Does |
|---|---|
| `complete(name, jobs, output)` | Completes active jobs, storing an optional output. |
| `complete_with(name, jobs, CompleteOptions::default().output(json).include_queued())` | Also completes jobs that are still waiting. |
| `fail(name, jobs, output)` | Fails jobs; they retry while they have retries left, then go to their dead letter queue. |
| `cancel(name, jobs)` | Cancels jobs that have not finished. |
| `resume(name, &ids)` | Puts cancelled jobs back in the queue. |
| `retry(name, &ids)` | Moves failed jobs back to retry, granting each one more retry. |
| `restore(name, &ids)` | Puts jobs back to created, as if no worker had fetched them. |
| `delete_job(name, jobs)` | Removes jobs, whatever their state. |
| `touch(name, jobs)` | Refreshes the heartbeat of active jobs. |
| `find_job(name, id)` | Reads one job with every field. |

Each returns a `CommandResponse` with the requested and affected counts; fenced commands also
fill `settled` with the ids that actually changed.

## Ids, jobs or attempts

`complete`, `fail`, `cancel`, `delete_job` and `touch` accept anything that converts into
`JobRefs`: a `JobId`, a `Vec<JobId>` or slice of ids, a `&Job` or slice of jobs, or `JobAttempt`s.

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
# let jobs = boss.fetch("emails", FetchOptions::default()).await?;
# let job = &jobs[0];
# let id = job.id();
boss.complete("emails", id, None).await?;          // by id
boss.complete("emails", &jobs, None).await?;       // by the jobs you fetched: fenced
boss.complete("emails", job.attempt(), None).await?;
# Ok(())
# }
```

## Why fencing matters

Picture a worker that stalls: its job expires, maintenance puts it back in the queue, a second
worker fetches it and starts over. Then the first worker wakes up and completes "its" job — the
second attempt's job.

Given jobs or attempts instead of bare ids, a command only acts on jobs that are **still active
under the attempt that was fetched** (same id *and* same retry count). The late completion of
the first worker changes nothing, and `settled` tells it so:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
# let jobs = boss.fetch("emails", FetchOptions::default()).await?;
let response = boss.complete("emails", &jobs, None).await?;
let lost: Vec<_> = jobs.iter()
    .filter(|job| !response.settled.as_ref().is_some_and(|ids| ids.contains(&job.id())))
    .collect();
# Ok(())
# }
```

Workers always use fenced commands, retry settles when the connection drops (after 250 ms,
then 1 s), and fence their heartbeats too.

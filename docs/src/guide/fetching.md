# Fetching by hand

Workers are the usual way to consume a queue. When you need full control, for example
processing inside a request or from your own scheduler, fetch and settle jobs yourself:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn deliver(_: &Value) -> Result<(), std::io::Error> { Ok(()) }
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use pg_boss::FetchOptions;

let options = FetchOptions::builder().batch_size(10).build()?;
let jobs = boss.fetch("emails", options).await?;

for job in &jobs {
    match deliver(job.data()).await {
        Ok(()) => boss.complete("emails", job, None).await?,
        Err(error) => boss.fail("emails", job, json!({ "error": error.to_string() })).await?,
    };
}
# Ok(())
# }
```

Fetched jobs are active: settle them before `expire_in`, or they are failed and retried.

| Option | Meaning |
|---|---|
| `batch_size` | How many jobs to claim. |
| `ignore_start_after` | Also claim jobs whose start time has not come yet. |
| `min_priority`, `max_priority` | Only claim jobs in this priority range. |
| `group_concurrency` | Respect per-group limits, as workers do. |
| `ignore_groups` | Skip jobs of these groups. |

`fetch_details` returns `JobDetails` (every stored field) instead of `Job`.

## Job leases

A fetched job that your code forgets, because of a `?` that returns early, a panic or a cancelled
future, stays active until `expire_in` runs out. `lease` fetches the same jobs, but hands each one
out in a `JobLease` that fails its job **at once** when it is dropped unsettled:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn deliver(_: &Value) -> Result<(), std::io::Error> { Ok(()) }
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
for lease in boss.lease("emails", FetchOptions::default()).await? {
    let to = lease.job().data()["to"].clone();
    deliver(&to).await?; // an error here drops the lease: the job is failed now, not later
    lease.complete(None).await?;
}
# Ok(())
# }
```

- `complete(output)` and `fail(output)` settle the job and end the lease.
- `release()` puts the job back in its queue as if it had never been fetched, **without spending
  a retry**: for work given up on purpose, such as at shutdown. Prefer it to dropping the lease
  whenever the job did nothing wrong.
- `into_job()` ends the lease without settling the job, which goes back to the usual rules.
- A dropped lease fails its job with a `{"name": "LeaseDropped"}` output. That spends a retry,
  as an expiration would, so retry limits and dead letter queues apply as usual.
- Every command a lease sends is fenced by the fetched attempt: a job that was settled some
  other way, or fetched again after an expiration, is left alone.
- A lease dropped outside the async runtime (on a plain thread) cannot reach the database; its
  job expires as usual.

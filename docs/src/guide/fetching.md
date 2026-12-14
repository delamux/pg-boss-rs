# Fetching by hand

Workers are the usual way to consume a queue. When you need full control, for example
processing inside a request or from your own scheduler, fetch and settle jobs yourself:

```rust
use pg_boss::FetchOptions;

let options = FetchOptions::builder().batch_size(10).build()?;
let jobs = boss.fetch("emails", options).await?;

for job in &jobs {
    match deliver(job.data()).await {
        Ok(()) => boss.complete("emails", job, None).await?,
        Err(error) => boss.fail("emails", job, json!({ "error": error.to_string() })).await?,
    };
}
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

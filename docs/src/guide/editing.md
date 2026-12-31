# Finding, updating and upserting

## Finding jobs

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use pg_boss::FindJobs;

let filters = FindJobs::builder()
    .key("user-42")                 // singleton key
    .data(json!({ "kind": "pdf" })) // payload contains this JSON
    .queued(true)                   // only waiting jobs
    .limit(100)
    .build()?;
let jobs = boss.find_jobs("exports", filters).await?;
# Ok(())
# }
```

`id`, `after` (for paging) and `limit` (1000 by default) are also available.

## Updating waiting jobs

`update` edits jobs that have not started yet, in place. Active and finished jobs are left alone.

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
# let id: JobId = "a1b2c3d4-0000-4000-8000-000000000001".parse()?;
use pg_boss::{JobTarget, JobUpdate, KeyMatch};

let changes = JobUpdate::builder()
    .priority(100)
    .start_after(StartAfter::Delay(Duration::ZERO))
    .data(json!({ "kind": "pdf", "urgent": true }))
    .build()?;

// By id, or by singleton key: the newest, the oldest, or all matching jobs.
let changed = boss.update("exports", JobTarget::Id(id), changes.clone()).await?;
let changed = boss.update("exports", JobTarget::Key("user-42".into(), KeyMatch::All), changes).await?;
# Ok(())
# }
```

Every send option can be changed, and `clear_dead_letter()`, `clear_heartbeat()` and
`clear_group()` remove them. When an edit makes a job due on a `notify` queue, workers are
woken.

## Upsert

`upsert` updates the matching waiting jobs, or sends a new job with the changes when none match.
It runs in one transaction and retries on serialization failures, so concurrent upserts of the
same key end with one job.

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
let result = boss
    .upsert("digest", JobTarget::key("user-42"), JobUpdate::builder().data(json!({ "n": 3 })).build()?)
    .await?;
# Ok(())
# }
```

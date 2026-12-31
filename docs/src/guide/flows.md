# Flows

A flow sends several jobs at once, where some wait for others to complete.

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use pg_boss::FlowJob;

let ids = boss
    .flow(vec![
        FlowJob::new("charge", "charge").data(json!({ "order": 7 })),
        FlowJob::new("pack", "pack").data(json!({ "order": 7 })),
        FlowJob::new("ship", "ship")
            .data(json!({ "order": 7 }))
            .depends_on(["charge", "pack"]),
    ])
    .await?;
// ids: reference → job id
# Ok(())
# }
```

`FlowJob::new(reference, queue)`: the reference names the job inside the flow, the queue is where
it is sent. `options(SendOptions)` sets per-job options. The flow is sent in one transaction and
rejected if its references contain a cycle.

## Typed flows

With [typed queues](typed.md), each step's payload is checked by the compiler, and a dependent
job reads what the jobs it waited for returned:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# #[derive(serde::Serialize, serde::Deserialize)]
# struct Order { id: u64 }
# #[derive(serde::Deserialize)]
# struct Charged { receipt: String }
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
# let job = boss.fetch("ship", FetchOptions::default()).await?.remove(0);
let charges = boss.queue::<Order>("charge")?;
let ships = boss.queue::<Order>("ship")?;
let order = Order { id: 7 };
boss.flow(vec![
    charges.flow_job("charge", &order)?,
    ships.flow_job("ship", &order)?.depends_on(["charge"]),
])
.await?;

// in the "ship" handler
let outputs = boss.dependency_outputs("ship", job.id(), Page::default()).await?;
let charged: Charged = outputs[0].output_as()?;
# Ok(())
# }
```

`dependency_outputs(name, id, page)` lists the jobs a job waits for with the output each
completed with, ordered by queue then id, in one query. A [`Page`](#pages) holds up to 1000 by
default. `output_as::<T>()` deserializes an
output (a job completed without output reads as `null`).

## How dependencies resolve

- A job with unfinished dependencies is **blocked**: it exists but cannot be fetched.
- When a dependency completes, the flow resolver (a background task, every `flow_interval`)
  releases jobs whose dependencies are all complete. `resolve_flow()` runs a pass on demand,
  and `drain()` resolves flows as it goes.

## Inspecting a flow

| Method | Returns |
|---|---|
| `dependencies(name, id, page)` | The jobs this job waits for. |
| `dependents(name, id, page)` | The jobs waiting for this job. |
| `JobDetails::blocked()`, `blocking()`, `pending_dependencies()` | A job's place in its flow. |

Rows of `job_dependency` whose jobs are gone are cleaned up by maintenance.

## Pages

Listings that can grow take a `Page`: where to start and how many to return.

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
# let id: JobId = "a1b2c3d4-0000-4000-8000-000000000001".parse()?;
use pg_boss::Page;

let first = boss.dependents("charge", id, Page::default().limit(100)).await?;
if let Some(last) = first.last() {
    let next = boss
        .dependents("charge", id, Page::default().after(last.clone()).limit(100))
        .await?;
}
# Ok(())
# }
```

The same type pages `queues_page`, `schedules`, `subscriptions` and `blocked_keys`; each says
what its cursor is.

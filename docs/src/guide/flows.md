# Flows

A flow sends several jobs at once, where some wait for others to complete.

```rust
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
```

`FlowJob::new(reference, queue)`: the reference names the job inside the flow, the queue is where
it is sent. `options(SendOptions)` sets per-job options. The flow is sent in one transaction and
rejected if its references contain a cycle.

## Typed flows

With [typed queues](typed.md), each step's payload is checked by the compiler, and a dependent
job reads what the jobs it waited for returned:

```rust
let charges = boss.queue::<Order>("charge")?;
let ships = boss.queue::<Order>("ship")?;
let order = Order { id: 7 };
boss.flow(vec![
    charges.flow_job("charge", &order)?,
    ships.flow_job("ship", &order)?.depends_on(["charge"]),
])
.await?;

// in the "ship" handler
let outputs = boss.dependency_outputs("ship", job.id(), None, None).await?;
let charged: Charged = outputs[0].output_as()?;
```

`dependency_outputs(name, id, after, limit)` lists the jobs a job waits for with the output each
completed with, ordered by queue then id, in one query. `output_as::<T>()` deserializes an
output (a job completed without output reads as `null`).

## How dependencies resolve

- A job with unfinished dependencies is **blocked**: it exists but cannot be fetched.
- When a dependency completes, the flow resolver (a background task, every `flow_interval`)
  releases jobs whose dependencies are all complete. `resolve_flow()` runs a pass on demand,
  and `drain()` resolves flows as it goes.

## Inspecting a flow

| Method | Returns |
|---|---|
| `get_dependencies(name, id, after, limit)` | The jobs this job waits for. |
| `get_dependents(name, id, after, limit)` | The jobs waiting for this job. |
| `JobDetails::blocked()`, `blocking()`, `pending_dependencies()` | A job's place in its flow. |

Rows of `job_dependency` whose jobs are gone are cleaned up by maintenance.

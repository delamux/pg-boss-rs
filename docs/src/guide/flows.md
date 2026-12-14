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

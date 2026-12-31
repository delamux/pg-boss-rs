# Cancellation and heartbeats

## The job signal

Every job handed to a handler carries a `JobSignal`. It trips when the worker gives the job up:

| `CancelReason` | When |
|---|---|
| `Timeout` | The handler ran past the job's `expire_in`. |
| `Shutdown` | `stop_with` reached its grace deadline while the handler was running. |
| `ClaimLost` | A heartbeat found the job no longer belongs to this attempt (it expired and was retried elsewhere). |

Long handlers should watch it and stop early:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn render_video(_: &Value) -> Result<(), std::io::Error> { Ok(()) }
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
boss.work("render", WorkOptions::default(), |jobs| async move {
    let signal = jobs[0].signal().clone();
    tokio::select! {
        result = render_video(jobs[0].data()) => result?,
        () = signal.cancelled() => {
            tracing::warn!(reason = ?signal.reason(), "render abandoned");
        }
    }
    Ok::<Value, HandlerError>(Value::Null)
})
.await?;
# Ok(())
# }
```

`is_cancelled()` checks without waiting. Neither ties a handler to a runtime: the signal exposes
no `tokio_util` token (`token()`, deprecated in 0.2.0, was removed in 0.3.0).

## Heartbeats

A job sent with `heartbeat(interval)` (or on a queue with a heartbeat) must be touched at least
that often while it is active, or the supervisor fails it. This catches crashed workers long
before `expire_in`.

Workers touch their jobs automatically every `heartbeat_refresh` (half the interval by default).
The touch is fenced: when it finds a job's claim gone, it trips that job's signal with
`ClaimLost`.

Outside a worker, touch jobs by hand:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
# let jobs = boss.fetch("render", FetchOptions::default()).await?;
let response = boss.touch("render", &jobs).await?;
# Ok(())
# }
```

## Progress

A running job can say how far it has come. `progress` stores a fraction from 0 to 1, with an
optional message, under the `progress` key of the job's output, and refreshes its heartbeat as
`touch` does:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# const FRAMES: usize = 24;
# fn frames(_: &Job) -> std::ops::Range<usize> { 0..FRAMES }
# async fn render(_: usize) -> Result<(), std::io::Error> { Ok(()) }
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use pg_boss::Progress;

let reporter = boss.clone();
boss.work("render", WorkOptions::default(), move |jobs| {
    let boss = reporter.clone();
    async move {
        for (step, frame) in frames(&jobs[0]).enumerate() {
            render(frame).await?;
            let done = (step + 1) as f64 / FRAMES as f64;
            boss.progress("render", &jobs[0], Progress::new(done)?.with_message(format!("frame {step}")))
                .await?;
        }
        Ok(Value::Null)
    }
})
.await?;
# Ok(())
# }
```

Anyone can read it while the job runs, from any process, with `find_job(..).progress()`;
pg-boss on Node sees it in the job's `output`. What a failed attempt left in the output stays
beside it, and completing or failing the job replaces the output, progress included. Like every
settle command, it is fenced by the attempt: only a job still active under the attempt it was
fetched with changes. Each job that changes also emits `Event::Progress` on this client.
For a `TypedJob` or a lease, pass `job.job()`.

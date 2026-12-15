# Cancellation and heartbeats

## The job signal

Every job handed to a handler carries a `JobSignal`. It trips when the worker gives the job up:

| `CancelReason` | When |
|---|---|
| `Timeout` | The handler ran past the job's `expire_in`. |
| `Shutdown` | `stop_with` reached its grace deadline while the handler was running. |
| `ClaimLost` | A heartbeat found the job no longer belongs to this attempt (it expired and was retried elsewhere). |

Long handlers should watch it and stop early:

```rust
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

```rust
let response = boss.touch("render", &jobs).await?;
```

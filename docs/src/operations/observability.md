# Events and observability

## Events

`events()` returns an `EventStream`. Each subscriber buffers 256 events; one that falls behind
gets `EventStreamError::Lagged(missed)` once and carries on, and `EventStreamError::Closed` ends
the stream:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use pg_boss::{Event, EventStreamError};

let mut events = boss.events();
tokio::spawn(async move {
    loop {
        match events.recv().await {
            Ok(Event::Error { source, message }) => tracing::error!(source, %message),
            Ok(Event::Warning { kind, message, .. }) => tracing::warn!(%kind, %message),
            Ok(_) | Err(EventStreamError::Lagged(_)) => {}
            Err(_) => break, // the client stopped and closed the stream
        }
    }
});
# Ok(())
# }
```

`try_recv()` returns the next buffered event without waiting, `Ok(None)` when there is none.

| Event | When |
|---|---|
| `Error` | A background task failed; it carries on and tries again later. |
| `Warning { kind, message, data }` | See [Maintenance and warnings](maintenance.md). |
| `Wip(Vec<WipData>)` | The workers with jobs in hand, at most every two seconds. |
| `Listening { attempts }` | LISTEN/NOTIFY is connected. |
| `Bam(BamEvent)` | A deferred migration command started, finished, failed or was rejected. |
| `Flow { .. }` | The flow resolver released jobs. |
| `Progress { queue, id, progress }` | A running job reported its progress through `progress`. |
| `CircuitOpened { queue, cool_down }` | A worker's circuit breaker opened: it stops fetching until a probe finds the service back. |
| `CircuitClosed { queue }` | A worker's circuit breaker closed: it fetches as usual again. |
| `Stopped` | The client stopped. |

`wip()` reads the current work-in-progress without waiting for an event.

## OpenTelemetry

With the `opentelemetry` feature:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
# let url = "postgres://localhost/app";
# let tracer_provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
# let meter_provider = opentelemetry_sdk::metrics::SdkMeterProvider::builder().build();
use pg_boss::TelemetryOptions;

let boss = PgBoss::builder()
    .connection_string(url)
    .opentelemetry(TelemetryOptions::default()
        .tracer_provider(tracer_provider)
        .meter_provider(meter_provider)
        .propagate_context(true))   // carry the trace from send to process
    .build()?;
# Ok(())
# }
```

Spans follow the OpenTelemetry messaging conventions: `send` (also for scheduled jobs and
publishes), `receive` for fetches, `process` around each handler call, and `settle` for complete
and fail. With context propagation, the sender's trace context is stored on the job and the
`process` span links to it.

## Metrics

Both the `opentelemetry` and the `metrics` features record:

| Metric | Kind |
|---|---|
| `messaging.client.sent.messages` | counter |
| `messaging.client.consumed.messages` | counter |
| `messaging.client.operation.duration` | histogram |
| `messaging.process.duration` | histogram |
| `pgboss.queue.jobs` | gauge, by queue and state |

With `metrics`, they go through the [`metrics`](https://docs.rs/metrics) facade to whatever
recorder you install (Prometheus, StatsD…), with no OpenTelemetry dependency.

## Middleware

For logging per batch without telemetry, see the [`Tracing` middleware](../guide/middleware.md).

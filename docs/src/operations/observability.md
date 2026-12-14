# Events and observability

## Events

`events()` returns a `tokio::sync::broadcast::Receiver<Event>`:

```rust
use pg_boss::Event;

let mut events = boss.events();
tokio::spawn(async move {
    while let Ok(event) = events.recv().await {
        match event {
            Event::Error { .. } => tracing::error!(?event, "pg-boss background error"),
            Event::Warning { kind, message, .. } => tracing::warn!(%kind, %message),
            _ => {}
        }
    }
});
```

| Event | When |
|---|---|
| `Error` | A background task failed; it carries on and tries again later. |
| `Warning { kind, message, data }` | See [Maintenance and warnings](maintenance.md). |
| `Wip(Vec<WipData>)` | The workers with jobs in hand, at most every two seconds. |
| `Listening { attempts }` | LISTEN/NOTIFY is connected. |
| `Bam(BamEvent)` | A deferred migration command started, finished, failed or was rejected. |
| `Flow { .. }` | The flow resolver released jobs. |
| `Stopped` | The client stopped. |

`get_wip_data()` reads the current work-in-progress without waiting for an event.

## OpenTelemetry

With the `opentelemetry` feature:

```rust
use pg_boss::TelemetryOptions;

let boss = PgBoss::builder()
    .connection_string(url)
    .opentelemetry(TelemetryOptions::default()
        .tracer_provider(tracer_provider)
        .meter_provider(meter_provider)
        .propagate_context(true))   // carry the trace from send to process
    .build()?;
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

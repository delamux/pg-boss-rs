#![cfg(feature = "opentelemetry")]

mod common;

use std::{collections::BTreeSet, time::Duration};

use opentelemetry::{KeyValue, Value as OtelValue, trace::SpanKind};
use opentelemetry_sdk::{
    metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider},
    propagation::TraceContextPropagator,
    trace::{InMemorySpanExporter, SdkTracerProvider, SpanData},
};
use pg_boss::{FetchOptions, PgBoss, QueueOptions, SendOptions, TelemetryOptions, WorkOptions};
use serde_json::Value;
use uuid::Uuid;

struct Traced {
    boss: PgBoss,
    spans: InMemorySpanExporter,
    metrics: InMemoryMetricExporter,
    meters: SdkMeterProvider,
}

async fn traced(schema: &str, propagate: bool) -> Traced {
    let spans = InMemorySpanExporter::default();
    let tracer = SdkTracerProvider::builder()
        .with_simple_exporter(spans.clone())
        .build();
    let metrics = InMemoryMetricExporter::default();
    let meters = SdkMeterProvider::builder()
        .with_reader(PeriodicReader::builder(metrics.clone()).build())
        .build();
    let options = TelemetryOptions::default()
        .tracer_provider(tracer)
        .meter_provider(meters.clone())
        .propagator(TraceContextPropagator::new())
        .propagate_context(propagate);
    let boss = common::fresh_boss_with(schema, |builder| {
        builder
            .opentelemetry(options)
            .queue_cache_interval(Duration::from_secs(1))
    })
    .await;
    boss.create_queue(
        "q",
        QueueOptions::builder().build().unwrap(),
    )
    .await
    .unwrap();
    Traced {
        boss,
        spans,
        metrics,
        meters,
    }
}

fn finished(exporter: &InMemorySpanExporter) -> Vec<SpanData> {
    exporter.get_finished_spans().unwrap()
}

fn named<'a>(spans: &'a [SpanData], name: &str) -> &'a SpanData {
    spans
        .iter()
        .find(|span| span.name == name)
        .unwrap_or_else(|| panic!("no span named {name}"))
}

fn attribute<'a>(span: &'a SpanData, key: &str) -> Option<&'a OtelValue> {
    span.attributes
        .iter()
        .find(|KeyValue { key: name, .. }| name.as_str() == key)
        .map(|attribute| &attribute.value)
}

async fn wait_for_span(exporter: &InMemorySpanExporter, name: &str) {
    let seen = common::eventually(Duration::from_secs(10), || async {
        finished(exporter).iter().any(|span| span.name == name)
    })
    .await;
    assert!(seen, "no span named {name}");
}

fn metric_names(traced: &Traced) -> BTreeSet<String> {
    traced.meters.force_flush().unwrap();
    traced
        .metrics
        .get_finished_metrics()
        .unwrap()
        .iter()
        .flat_map(|resource| resource.scope_metrics())
        .flat_map(|scope| scope.metrics())
        .map(|metric| metric.name().to_string())
        .collect()
}

#[tokio::test]
async fn a_processed_job_continues_the_trace_its_send_started() {
    let traced = traced("otel_trace", true).await;
    traced
        .boss
        .work("q", WorkOptions::default(), |_| async {
            Ok(Value::Null)
        })
        .await
        .unwrap();
    let id = traced
        .boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap()
        .unwrap();
    wait_for_span(&traced.spans, "complete q").await;
    traced.boss.stop().await.unwrap();

    let spans = finished(&traced.spans);
    let send = named(&spans, "send q");
    assert_eq!(send.span_kind, SpanKind::Producer);
    assert_eq!(
        attribute(send, "messaging.system"),
        Some(&"pg-boss".into())
    );
    assert_eq!(
        attribute(send, "messaging.operation.type"),
        Some(&"send".into())
    );
    assert_eq!(
        attribute(send, "messaging.destination.name"),
        Some(&"q".into())
    );
    assert_eq!(
        attribute(send, "messaging.message.id"),
        Some(&id.to_string().into())
    );
    assert_eq!(
        attribute(send, "pgboss.schema"),
        Some(&"otel_trace".into())
    );
    assert_eq!(
        attribute(send, "db.namespace"),
        Some(&"pgboss|otel_trace".into())
    );

    let process = named(&spans, "process q");
    assert_eq!(process.span_kind, SpanKind::Consumer);
    assert_eq!(
        process.span_context.trace_id(),
        send.span_context.trace_id()
    );
    assert_eq!(
        process.parent_span_id,
        send.span_context.span_id()
    );
    assert_eq!(
        attribute(process, "messaging.message.id"),
        Some(&id.to_string().into())
    );
    assert_eq!(
        attribute(process, "pgboss.job.retry_count"),
        Some(&0i64.into())
    );

    let complete = named(&spans, "complete q");
    assert_eq!(complete.span_kind, SpanKind::Client);
    assert_eq!(
        complete.parent_span_id,
        process.span_context.span_id()
    );
}

#[tokio::test]
async fn a_fetch_is_a_receive_span_linked_to_each_send() {
    let traced = traced("otel_receive", true).await;
    let ids: BTreeSet<Uuid> = traced
        .boss
        .insert(
            "q",
            [
                (None, SendOptions::default()),
                (None, SendOptions::default()),
            ],
        )
        .await
        .unwrap()
        .into_iter()
        .collect();
    let options = FetchOptions::builder().batch_size(5).build().unwrap();
    let jobs = traced.boss.fetch("q", options).await.unwrap();
    assert_eq!(jobs.len(), 2);

    let spans = finished(&traced.spans);
    let insert = named(&spans, "insert q");
    assert_eq!(
        attribute(insert, "messaging.batch.message_count"),
        Some(&2i64.into())
    );
    let receive = named(&spans, "receive q");
    assert_eq!(receive.span_kind, SpanKind::Client);
    assert_eq!(
        attribute(receive, "messaging.batch.message_count"),
        Some(&2i64.into())
    );
    assert_eq!(receive.links.links.len(), 2);
    assert!(
        receive
            .links
            .iter()
            .all(|link| link.span_context.span_id() == insert.span_context.span_id())
    );
    assert_eq!(ids.len(), 2);
}

#[tokio::test]
async fn without_propagation_a_job_starts_a_trace_of_its_own() {
    let traced = traced("otel_unlinked", false).await;
    traced
        .boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap();
    let jobs = traced
        .boss
        .fetch("q", FetchOptions::default())
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1);
    let spans = finished(&traced.spans);
    assert!(named(&spans, "receive q").links.links.is_empty());
}

#[tokio::test]
async fn operations_are_measured() {
    let traced = traced("otel_metrics", false).await;
    traced
        .boss
        .send("q", None, SendOptions::default())
        .await
        .unwrap();
    let jobs = traced
        .boss
        .fetch("q", FetchOptions::default())
        .await
        .unwrap();
    traced
        .boss
        .complete("q", &[jobs[0].id()], None)
        .await
        .unwrap();

    // The queue gauge reports the queue cache, so it shows once the cache refreshed.
    let gauged = common::eventually(Duration::from_secs(5), || async {
        metric_names(&traced).contains("pgboss.queue.jobs")
    })
    .await;
    assert!(
        gauged,
        "pgboss.queue.jobs was never reported"
    );
    let names = metric_names(&traced);
    for name in [
        "messaging.client.operation.duration",
        "messaging.client.sent.messages",
        "messaging.client.consumed.messages",
    ] {
        assert!(
            names.contains(name),
            "missing {name} in {names:?}"
        );
    }
}

#[tokio::test]
async fn a_scheduled_job_is_sent_in_a_send_span_without_destination() {
    let traced = traced("sch_otel_cron", true).await;
    traced
        .boss
        .schedule(
            "q",
            "* * * * *",
            None,
            pg_boss::ScheduleOptions::default(),
        )
        .await
        .unwrap();
    let schema = traced.boss.schema();
    common::execute(
        traced.boss.pool(),
        format!("UPDATE {schema}.schedule SET sent_on = now() - interval '90 seconds'; UPDATE {schema}.version SET cron_on = NULL"),
    )
    .await;
    traced.boss.run_cron().await.unwrap();

    let spans = finished(&traced.spans);
    let send = named(&spans, "send");
    assert_eq!(send.span_kind, SpanKind::Producer);
    assert_eq!(
        attribute(send, "messaging.destination.name"),
        None
    );
    let batch = FetchOptions::builder().batch_size(10).build().unwrap();
    let jobs = traced.boss.fetch("q", batch).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(
        attribute(send, "messaging.message.id"),
        Some(&jobs[0].id().to_string().into())
    );
}

#[tokio::test]
async fn per_job_results_settle_in_spans_of_their_own() {
    let traced = traced("sch_otel_per_job", true).await;
    let completed = traced
        .boss
        .send(
            "q",
            serde_json::json!({"ok": true}),
            SendOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    let failed = traced
        .boss
        .send(
            "q",
            serde_json::json!({"ok": false}),
            SendOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    let options = WorkOptions::builder().batch_size(2).build().unwrap();
    traced
        .boss
        .work_per_job("q", options, |jobs| async move {
            Ok(jobs
                .iter()
                .map(|job| match job.data()["ok"].as_bool() {
                    Some(true) => pg_boss::JobResult::completed(job.id(), Value::Null),
                    _ => pg_boss::JobResult::failed(job.id(), Value::Null),
                })
                .collect())
        })
        .await
        .unwrap();
    wait_for_span(&traced.spans, "fail q").await;
    traced.boss.stop().await.unwrap();

    let spans = finished(&traced.spans);
    assert_eq!(
        attribute(
            named(&spans, "complete q"),
            "messaging.message.id"
        ),
        Some(&completed.to_string().into())
    );
    assert_eq!(
        attribute(
            named(&spans, "fail q"),
            "messaging.message.id"
        ),
        Some(&failed.to_string().into())
    );
}

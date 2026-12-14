//! OpenTelemetry spans and metrics, built on the `opentelemetry` API crate.

use std::{
    future::Future,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};

use opentelemetry::{
    Context, InstrumentationScope, KeyValue, Value as OtelValue,
    global::{self, BoxedSpan, BoxedTracer, ObjectSafeTracerProvider},
    metrics::{Counter, Histogram, MeterProvider, ObservableGauge},
    propagation::TextMapPropagator,
    trace::{FutureExt, Link, SpanContext, SpanKind, Status, TraceContextExt, Tracer, WithContext},
};
use serde_json::Value;

use crate::telemetry::conventions::{
    AttributeValue, Attributes, DURATION_BUCKETS, INSTRUMENTATION_SCOPE, MESSAGING_SYSTEM,
    Namespace, OTHER_ERROR, Operation, TraceCarrier, attr, base_attributes, carrier_from_json,
    carrier_to_json, message_attributes, metric, metric_attributes, queue_job_states, span_name,
};
use crate::{
    Error,
    domain::{Job, JobId},
};

type SharedMeterProvider = Arc<dyn MeterProvider + Send + Sync>;
type SharedPropagator = Arc<dyn TextMapPropagator + Send + Sync>;
type SharedTracerProvider = Arc<dyn ObjectSafeTracerProvider + Send + Sync>;

/// How a client reports to OpenTelemetry. By default it is on, writes spans and metrics to the
/// globally registered providers, and stores no trace context on jobs.
#[derive(Clone, Default)]
pub struct TelemetryOptions {
    disabled: bool,
    propagate_context: bool,
    propagator: Option<SharedPropagator>,
    tracer_provider: Option<SharedTracerProvider>,
    meter_provider: Option<SharedMeterProvider>,
}

impl std::fmt::Debug for TelemetryOptions {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TelemetryOptions")
            .field("enabled", &!self.disabled)
            .field(
                "propagate_context",
                &self.propagate_context,
            )
            .field("propagator", &self.propagator.is_some())
            .field(
                "tracer_provider",
                &self.tracer_provider.is_some(),
            )
            .field(
                "meter_provider",
                &self.meter_provider.is_some(),
            )
            .finish()
    }
}

impl TelemetryOptions {
    /// Whether to emit spans and metrics and store trace context at all. Defaults to true.
    pub fn enabled(mut self, enabled: bool) -> Self {
        self.disabled = !enabled;
        self
    }

    /// Stores the trace context active at send on each job, so the span that processes it
    /// continues the producer's trace. Defaults to false.
    pub fn propagate_context(mut self, propagate: bool) -> Self {
        self.propagate_context = propagate;
        self
    }

    /// The propagator that writes and reads the stored trace context. Defaults to the global one.
    pub fn propagator(
        mut self,
        propagator: impl TextMapPropagator + Send + Sync + 'static,
    ) -> Self {
        self.propagator = Some(Arc::new(propagator));
        self
    }

    /// The tracer provider to create spans with. Defaults to the global one.
    pub fn tracer_provider(
        mut self,
        provider: impl ObjectSafeTracerProvider + Send + Sync + 'static,
    ) -> Self {
        self.tracer_provider = Some(Arc::new(provider));
        self
    }

    /// The meter provider to create instruments with. Defaults to the global one, looked up on
    /// each use so a provider registered after the client started still gets metrics.
    pub fn meter_provider(mut self, provider: impl MeterProvider + Send + Sync + 'static) -> Self {
        self.meter_provider = Some(Arc::new(provider));
        self
    }

    pub(crate) fn is_enabled(&self) -> bool {
        !self.disabled
    }
}

struct Instruments {
    operation_duration: Histogram<f64>,
    sent_messages: Counter<u64>,
    consumed_messages: Counter<u64>,
    process_duration: Histogram<f64>,
    _queue_jobs: ObservableGauge<u64>,
}

/// The queue counts the gauge reports, as of the last queue cache refresh.
#[derive(Default)]
struct QueueSnapshot {
    observing: AtomicBool,
    counts: RwLock<Vec<(String, crate::domain::QueueCounts)>>,
}

pub(crate) struct Otel {
    propagate: bool,
    propagator: Option<SharedPropagator>,
    tracer: BoxedTracer,
    meter_provider: Option<SharedMeterProvider>,
    namespace: Arc<RwLock<Namespace>>,
    instruments: Mutex<Option<(SharedMeterProvider, Arc<Instruments>)>>,
    queues: Arc<QueueSnapshot>,
}

impl std::fmt::Debug for Otel {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Otel")
            .field("propagate", &self.propagate)
            .finish_non_exhaustive()
    }
}

fn key_values(attributes: &Attributes) -> Vec<KeyValue> {
    attributes
        .iter()
        .map(|(key, value)| {
            let value = match value {
                AttributeValue::Text(text) => OtelValue::from(text.clone()),
                AttributeValue::Int(number) => OtelValue::from(*number),
            };
            KeyValue::new(*key, value)
        })
        .collect()
}

fn scope() -> InstrumentationScope {
    InstrumentationScope::builder(INSTRUMENTATION_SCOPE)
        .with_version(env!("CARGO_PKG_VERSION"))
        .build()
}

impl Otel {
    pub(crate) fn new(options: &TelemetryOptions, schema: &str) -> Option<Self> {
        options.is_enabled().then(|| Self {
            propagate: options.propagate_context,
            propagator: options.propagator.clone(),
            tracer: options.tracer_provider.as_ref().map_or_else(
                || global::tracer_with_scope(scope()),
                |provider| BoxedTracer::new(provider.boxed_tracer(scope())),
            ),
            meter_provider: options.meter_provider.clone(),
            namespace: Arc::new(RwLock::new(Namespace::new(schema))),
            instruments: Mutex::default(),
            queues: Arc::default(),
        })
    }

    pub(crate) fn set_database(&self, database: &str) {
        if let Ok(mut namespace) = self.namespace.write() {
            *namespace = namespace.clone().in_database(database);
        }
    }

    fn attributes(&self, operation: Operation, destination: Option<&str>) -> Attributes {
        self.namespace
            .read()
            .map(|namespace| base_attributes(&namespace, operation, destination))
            .unwrap_or_default()
    }

    /// The instruments of the current meter provider, rebuilt when the provider changed.
    fn instruments(&self) -> Option<Arc<Instruments>> {
        let provider = self
            .meter_provider
            .clone()
            .unwrap_or_else(global::meter_provider);
        let mut cached = self.instruments.lock().ok()?;
        if let Some((current, instruments)) = cached.as_ref()
            && Arc::ptr_eq(current, &provider)
        {
            return Some(instruments.clone());
        }
        let instruments = Arc::new(self.build_instruments(provider.as_ref()));
        *cached = Some((provider, instruments.clone()));
        Some(instruments)
    }

    fn build_instruments(&self, provider: &(dyn MeterProvider + Send + Sync)) -> Instruments {
        let meter = provider.meter_with_scope(scope());
        let queues = self.queues.clone();
        let namespace = self.namespace.clone();
        Instruments {
            operation_duration: meter
                .f64_histogram(metric::OPERATION_DURATION)
                .with_description(
                    "Duration of messaging operation initiated by a producer or consumer client.",
                )
                .with_unit("s")
                .with_boundaries(DURATION_BUCKETS.to_vec())
                .build(),
            sent_messages: meter
                .u64_counter(metric::SENT_MESSAGES)
                .with_description("Number of messages producer attempted to send to the broker.")
                .with_unit("{message}")
                .build(),
            consumed_messages: meter
                .u64_counter(metric::CONSUMED_MESSAGES)
                .with_description("Number of messages that were delivered to the application.")
                .with_unit("{message}")
                .build(),
            process_duration: meter
                .f64_histogram(metric::PROCESS_DURATION)
                .with_description("Duration of processing operation.")
                .with_unit("s")
                .with_boundaries(DURATION_BUCKETS.to_vec())
                .build(),
            _queue_jobs: meter
                .u64_observable_gauge(metric::QUEUE_JOBS)
                .with_description("Jobs in a queue by state, as of the last queue cache refresh.")
                .with_unit("{job}")
                .with_callback(move |observer| {
                    if !queues.observing.load(Ordering::SeqCst) {
                        return;
                    }
                    let namespace = namespace
                        .read()
                        .map(|namespace| namespace.attributes())
                        .unwrap_or_default();
                    let Ok(counts) = queues.counts.read() else {
                        return;
                    };
                    for (name, counts) in counts.iter() {
                        let mut base: Attributes = vec![
                            (
                                attr::MESSAGING_SYSTEM,
                                MESSAGING_SYSTEM.into(),
                            ),
                            (
                                attr::DESTINATION_NAME,
                                name.as_str().into(),
                            ),
                        ];
                        base.extend(namespace.iter().cloned());
                        for (state, count) in queue_job_states(counts) {
                            let mut attributes = base.clone();
                            attributes.push((attr::JOB_STATE, state.into()));
                            observer.observe(count, &key_values(&attributes));
                        }
                    }
                })
                .build(),
        }
    }

    pub(crate) fn observe_queues(&self, counts: Vec<(String, crate::domain::QueueCounts)>) {
        if let Ok(mut current) = self.queues.counts.write() {
            *current = counts;
        }
        self.queues.observing.store(true, Ordering::SeqCst);
        self.instruments();
    }

    pub(crate) fn unobserve_queues(&self) {
        self.queues.observing.store(false, Ordering::SeqCst);
    }

    fn inject(&self, cx: &Context) -> Option<Value> {
        let mut carrier = TraceCarrier::new();
        match &self.propagator {
            Some(propagator) => propagator.inject_context(cx, &mut carrier),
            None => global::get_text_map_propagator(|propagator| {
                propagator.inject_context(cx, &mut carrier);
            }),
        }
        carrier_to_json(&carrier)
    }

    fn extract(&self, carrier: &TraceCarrier) -> Context {
        let root = Context::new();
        match &self.propagator {
            Some(propagator) => propagator.extract_with_context(&root, carrier),
            None => global::get_text_map_propagator(|propagator| {
                propagator.extract_with_context(&root, carrier)
            }),
        }
    }

    fn carrier_of(job: &Job) -> Option<TraceCarrier> {
        job.trace_context.as_ref().and_then(carrier_from_json)
    }

    fn span_context(&self, job: &Job) -> Option<SpanContext> {
        Self::carrier_of(job)
            .map(|carrier| self.extract(&carrier).span().span_context().clone())
            .filter(SpanContext::is_valid)
    }

    fn links(&self, jobs: &[Job]) -> Vec<Link> {
        jobs.iter()
            .filter_map(|job| self.span_context(job))
            .map(Link::with_context)
            .collect()
    }

    fn start(
        &self,
        operation: Operation,
        destination: Option<&str>,
        kind: SpanKind,
        attributes: &Attributes,
        links: Vec<Link>,
        parent: &Context,
    ) -> BoxedSpan {
        self.tracer
            .span_builder(span_name(operation, destination))
            .with_kind(kind)
            .with_attributes(key_values(attributes))
            .with_links(links)
            .start_with_context(&self.tracer, parent)
    }

    pub(crate) async fn send<T, F, Fut>(
        &self,
        operation: Operation,
        destination: Option<&str>,
        attempted: crate::telemetry::Attempted<T>,
        ids_of: fn(&T) -> Vec<JobId>,
        send: F,
    ) -> Result<T, Error>
    where
        F: FnOnce(Option<Value>) -> Fut,
        Fut: Future<Output = Result<T, Error>>,
    {
        let mut attributes = self.attributes(operation, destination);
        if let crate::telemetry::Attempted::Jobs(count) = attempted
            && count > 1
        {
            attributes.push((
                attr::BATCH_MESSAGE_COUNT,
                AttributeValue::from(count),
            ));
        }
        let span = self.start(
            operation,
            destination,
            SpanKind::Producer,
            &attributes,
            Vec::new(),
            &Context::current(),
        );
        let cx = Context::current_with_span(span);
        let carrier = self.propagate.then(|| self.inject(&cx)).flatten();
        let started = Instant::now();
        let result = send(carrier).with_context(cx.clone()).await;
        let span = cx.span();
        match &result {
            Ok(value) => {
                let ids = ids_of(value);
                let sent = attempted.count(value);
                if let ([id], 1) = (ids.as_slice(), sent) {
                    span.set_attribute(KeyValue::new(
                        attr::MESSAGE_ID,
                        id.to_string(),
                    ));
                }
                self.record_send(
                    started,
                    sent,
                    &metric_attributes(&attributes, None),
                );
            }
            Err(error) => {
                let kind = crate::telemetry::conventions::error_type(error);
                span.set_attribute(KeyValue::new(
                    attr::ERROR_TYPE,
                    kind.clone(),
                ));
                span.set_status(Status::error(error.to_string()));
                let sent = match attempted {
                    crate::telemetry::Attempted::Jobs(count) => count,
                    crate::telemetry::Attempted::Counted(_) => 0,
                };
                self.record_send(
                    started,
                    sent,
                    &metric_attributes(&attributes, Some(&kind)),
                );
            }
        }
        span.end();
        result
    }

    fn record_send(&self, started: Instant, sent: usize, attributes: &Attributes) {
        if let Some(instruments) = self.instruments() {
            let attributes = key_values(attributes);
            instruments.operation_duration.record(
                started.elapsed().as_secs_f64(),
                &attributes,
            );
            if sent > 0 {
                instruments.sent_messages.add(
                    u64::try_from(sent).unwrap_or(u64::MAX),
                    &attributes,
                );
            }
        }
    }

    pub(crate) async fn receive<F, Fut>(
        &self,
        destination: &str,
        fetch: F,
    ) -> Result<Vec<Job>, Error>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Vec<Job>, Error>>,
    {
        let attributes = self.attributes(Operation::Receive, Some(destination));
        let span = self.start(
            Operation::Receive,
            Some(destination),
            SpanKind::Client,
            &attributes,
            Vec::new(),
            &Context::current(),
        );
        let cx = Context::current_with_span(span);
        let started = Instant::now();
        let result = fetch().with_context(cx.clone()).await;
        let span = cx.span();
        let instruments = self.instruments();
        match &result {
            Ok(jobs) => {
                let ids: Vec<JobId> = jobs.iter().map(Job::id).collect();
                key_values(&message_attributes(&ids))
                    .into_iter()
                    .for_each(|value| span.set_attribute(value));
                self.links(jobs)
                    .into_iter()
                    .for_each(|link| span.add_link(link.span_context, link.attributes));
                let metric = key_values(&metric_attributes(&attributes, None));
                instruments.inspect(|instruments| {
                    instruments
                        .operation_duration
                        .record(started.elapsed().as_secs_f64(), &metric);
                    if !jobs.is_empty() {
                        instruments.consumed_messages.add(
                            u64::try_from(jobs.len()).unwrap_or(u64::MAX),
                            &metric,
                        );
                    }
                });
            }
            Err(error) => {
                let kind = crate::telemetry::conventions::error_type(error);
                span.set_attribute(KeyValue::new(
                    attr::ERROR_TYPE,
                    kind.clone(),
                ));
                span.set_status(Status::error(error.to_string()));
                let metric = key_values(&metric_attributes(
                    &attributes,
                    Some(&kind),
                ));
                instruments.inspect(|instruments| {
                    instruments
                        .operation_duration
                        .record(started.elapsed().as_secs_f64(), &metric);
                });
            }
        }
        span.end();
        result
    }

    pub(crate) fn consumed(&self, destination: &str, count: usize) {
        if count == 0 {
            return;
        }
        let attributes = metric_attributes(
            &self.attributes(Operation::Process, Some(destination)),
            None,
        );
        if let Some(instruments) = self.instruments() {
            instruments.consumed_messages.add(
                u64::try_from(count).unwrap_or(u64::MAX),
                &key_values(&attributes),
            );
        }
    }

    /// Starts a CONSUMER `process` span. A batch of one continues the trace its send started; a
    /// larger batch starts a trace of its own linked to every send. The parent is never the
    /// caller's context: a worker loop has nothing to do with whoever called `work`.
    pub(crate) fn process(&self, destination: &str, jobs: &[Job]) -> OtelProcess {
        let mut attributes = self.attributes(Operation::Process, Some(destination));
        let (parent, links) = match jobs {
            [job] => {
                attributes.push((
                    attr::MESSAGE_ID,
                    job.id().to_string().into(),
                ));
                attributes.push((
                    attr::RETRY_COUNT,
                    job.retry_count().into(),
                ));
                let parent = Self::carrier_of(job).map_or_else(Context::new, |carrier| {
                    self.extract(&carrier)
                });
                (parent, Vec::new())
            }
            _ => {
                attributes.push((
                    attr::BATCH_MESSAGE_COUNT,
                    jobs.len().into(),
                ));
                (Context::new(), self.links(jobs))
            }
        };
        let span = self.start(
            Operation::Process,
            Some(destination),
            SpanKind::Consumer,
            &attributes,
            links,
            &parent,
        );
        OtelProcess {
            cx: parent.with_span(span),
            attributes,
            started: Instant::now(),
            instruments: self.instruments(),
        }
    }

    pub(crate) async fn settle<T, F, Fut>(
        &self,
        operation: Operation,
        destination: &str,
        ids: &[JobId],
        settle: F,
    ) -> Result<T, Error>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, Error>>,
    {
        let mut attributes = self.attributes(operation, Some(destination));
        attributes.extend(message_attributes(ids));
        let span = self.start(
            operation,
            Some(destination),
            SpanKind::Client,
            &attributes,
            Vec::new(),
            &Context::current(),
        );
        let cx = Context::current_with_span(span);
        let started = Instant::now();
        let result = settle().with_context(cx.clone()).await;
        let span = cx.span();
        let kind = result
            .as_ref()
            .err()
            .map(crate::telemetry::conventions::error_type);
        if let Err(error) = &result {
            let kind = kind.clone().unwrap_or_else(|| OTHER_ERROR.to_string());
            span.set_attribute(KeyValue::new(attr::ERROR_TYPE, kind));
            span.set_status(Status::error(error.to_string()));
        }
        if let Some(instruments) = self.instruments() {
            instruments.operation_duration.record(
                started.elapsed().as_secs_f64(),
                &key_values(&metric_attributes(
                    &attributes,
                    kind.as_deref(),
                )),
            );
        }
        span.end();
        result
    }
}

/// A running `process` span.
pub(crate) struct OtelProcess {
    cx: Context,
    attributes: Attributes,
    started: Instant,
    instruments: Option<Arc<Instruments>>,
}

impl OtelProcess {
    /// Runs `future` with the span as its active context, so a handler's own spans nest under it.
    pub(crate) fn wrap<F: Future>(&self, future: F) -> WithContext<F> {
        future.with_context(self.cx.clone())
    }

    /// Ends the span, recording `failure` as its error when the batch failed.
    pub(crate) fn finish(self, failure: Option<String>) {
        let span = self.cx.span();
        let kind = failure.is_some().then_some(OTHER_ERROR);
        if let Some(message) = failure {
            span.set_attribute(KeyValue::new(
                attr::ERROR_TYPE,
                OTHER_ERROR,
            ));
            span.set_status(Status::error(message));
        }
        if let Some(instruments) = &self.instruments {
            instruments.process_duration.record(
                self.started.elapsed().as_secs_f64(),
                &key_values(&metric_attributes(
                    &self.attributes,
                    kind,
                )),
            );
        }
        span.end();
    }
}

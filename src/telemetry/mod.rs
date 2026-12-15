//! Tracing and metrics for sends, fetches, processing and settling, following the OpenTelemetry
//! messaging conventions. Without the `opentelemetry` feature every call runs its operation and
//! records nothing.

pub(crate) mod conventions;

use std::future::Future;

use serde_json::Value;

#[cfg(feature = "metrics")]
use crate::adapters::telemetry_metrics as recorder;
#[cfg(feature = "opentelemetry")]
use crate::adapters::telemetry_otel;
use crate::{
    Error,
    domain::{Job, JobId, Queue},
};

#[cfg(feature = "opentelemetry")]
pub use crate::adapters::telemetry_otel::TelemetryOptions;
pub(crate) use conventions::Operation;

/// How many jobs a send attempts: a count known up front, or one read off its result.
#[derive(Clone, Copy)]
pub(crate) enum Attempted<T> {
    Jobs(usize),
    #[cfg_attr(not(feature = "opentelemetry"), allow(dead_code))]
    Counted(fn(&T) -> usize),
}

impl<T> Attempted<T> {
    #[cfg_attr(not(feature = "opentelemetry"), allow(dead_code))]
    pub(crate) fn count(self, result: &T) -> usize {
        match self {
            Self::Jobs(count) => count,
            Self::Counted(count) => count(result),
        }
    }
}

/// A client's telemetry: OpenTelemetry when the feature is on and telemetry is enabled.
#[derive(Debug, Default)]
pub(crate) struct Telemetry {
    #[cfg(feature = "opentelemetry")]
    otel: Option<telemetry_otel::Otel>,
}

impl Telemetry {
    #[cfg(feature = "opentelemetry")]
    pub(crate) fn new(options: &TelemetryOptions, schema: &str) -> Self {
        Self {
            otel: telemetry_otel::Otel::new(options, schema),
        }
    }

    /// Whether fetches should return each job's stored trace context.
    pub(crate) fn enabled(&self) -> bool {
        #[cfg(feature = "opentelemetry")]
        return self.otel.is_some();
        #[cfg(not(feature = "opentelemetry"))]
        false
    }

    /// Names the database in `db.namespace` once it is known.
    pub(crate) fn set_database(&self, _database: &str) {
        #[cfg(feature = "opentelemetry")]
        if let Some(otel) = &self.otel {
            otel.set_database(_database);
        }
    }

    /// Reports `pgboss.queue.jobs` from these queues until [`Telemetry::unobserve_queues`].
    pub(crate) fn observe_queues(&self, _queues: &[Queue]) {
        #[cfg(feature = "metrics")]
        _queues
            .iter()
            .for_each(|queue| recorder::queue_jobs(queue.name().as_str(), &queue.counts()));
        #[cfg(feature = "opentelemetry")]
        if let Some(otel) = &self.otel {
            otel.observe_queues(
                _queues
                    .iter()
                    .map(|queue| (queue.name().to_string(), queue.counts()))
                    .collect(),
            );
        }
    }

    pub(crate) fn unobserve_queues(&self) {
        #[cfg(feature = "opentelemetry")]
        if let Some(otel) = &self.otel {
            otel.unobserve_queues();
        }
    }

    /// Runs a job-creating operation in a PRODUCER span and hands it the trace context to store
    /// on each job, or `None` when there is nothing to propagate.
    pub(crate) async fn send<T, F, Fut>(
        &self,
        operation: Operation,
        destination: Option<&str>,
        attempted: Attempted<T>,
        ids_of: fn(&T) -> Vec<JobId>,
        send: F,
    ) -> Result<T, Error>
    where
        F: FnOnce(Option<Value>) -> Fut,
        Fut: Future<Output = Result<T, Error>>,
    {
        #[cfg(feature = "metrics")]
        let started = std::time::Instant::now();
        let result = self
            .send_traced(
                operation,
                destination,
                attempted,
                ids_of,
                send,
            )
            .await;
        #[cfg(feature = "metrics")]
        recorder::sent(
            operation,
            destination,
            result.as_ref().ok().map(|sent| ids_of(sent).len()),
            started.elapsed(),
        );
        result
    }

    async fn send_traced<T, F, Fut>(
        &self,
        operation: Operation,
        destination: Option<&str>,
        attempted: Attempted<T>,
        ids_of: fn(&T) -> Vec<JobId>,
        send: F,
    ) -> Result<T, Error>
    where
        F: FnOnce(Option<Value>) -> Fut,
        Fut: Future<Output = Result<T, Error>>,
    {
        #[cfg(feature = "opentelemetry")]
        if let Some(otel) = &self.otel {
            return otel
                .send(
                    operation,
                    destination,
                    attempted,
                    ids_of,
                    send,
                )
                .await;
        }
        let _ = (
            operation,
            destination,
            attempted,
            ids_of,
        );
        send(None).await
    }

    /// Wraps a fetch the application made itself in a CLIENT `receive` span linked to the send of
    /// every job it returned.
    pub(crate) async fn receive<F, Fut>(
        &self,
        destination: &str,
        fetch: F,
    ) -> Result<Vec<Job>, Error>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Vec<Job>, Error>>,
    {
        #[cfg(feature = "opentelemetry")]
        if let Some(otel) = &self.otel {
            return otel.receive(destination, fetch).await;
        }
        let _ = destination;
        fetch().await
    }

    /// Counts jobs a worker claimed. A worker's own fetch has no span: it polls on a timer, and a
    /// span per empty poll would bury the traces that matter.
    pub(crate) fn consumed(&self, _destination: &str, _count: usize) {
        #[cfg(feature = "metrics")]
        recorder::consumed(_destination, _count);
        #[cfg(feature = "opentelemetry")]
        if let Some(otel) = &self.otel {
            otel.consumed(_destination, _count);
        }
    }

    /// Starts the span a worker's batch is processed in.
    pub(crate) fn process(&self, _destination: &str, _jobs: &[Job]) -> Process {
        Process {
            #[cfg(feature = "metrics")]
            metrics: (
                _destination.to_string(),
                std::time::Instant::now(),
            ),
            #[cfg(feature = "opentelemetry")]
            otel: self
                .otel
                .as_ref()
                .map(|otel| otel.process(_destination, _jobs)),
        }
    }

    /// Wraps a call that settles or removes jobs in a CLIENT span.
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
        #[cfg(feature = "metrics")]
        let started = std::time::Instant::now();
        let result = self
            .settle_traced(operation, destination, ids, settle)
            .await;
        #[cfg(feature = "metrics")]
        recorder::settled(
            operation,
            destination,
            started.elapsed(),
            result.is_err(),
        );
        result
    }

    async fn settle_traced<T, F, Fut>(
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
        #[cfg(feature = "opentelemetry")]
        if let Some(otel) = &self.otel {
            return otel.settle(operation, destination, ids, settle).await;
        }
        let _ = (operation, destination, ids);
        settle().await
    }
}

/// A batch being processed, traced while telemetry is on.
pub(crate) struct Process {
    #[cfg(feature = "metrics")]
    metrics: (String, std::time::Instant),
    #[cfg(feature = "opentelemetry")]
    otel: Option<telemetry_otel::OtelProcess>,
}

impl Process {
    /// Runs `future` inside the process span.
    pub(crate) fn wrap<'a, F>(
        &self,
        future: F,
    ) -> std::pin::Pin<Box<dyn Future<Output = F::Output> + Send + 'a>>
    where
        F: Future + Send + 'a,
    {
        #[cfg(feature = "opentelemetry")]
        if let Some(otel) = &self.otel {
            return Box::pin(otel.wrap(future));
        }
        Box::pin(future)
    }

    /// Ends the span, with the batch's failure message when it failed.
    pub(crate) fn finish(self, _failure: Option<String>) {
        #[cfg(feature = "metrics")]
        recorder::processed(
            &self.metrics.0,
            self.metrics.1.elapsed(),
            _failure.is_some(),
        );
        #[cfg(feature = "opentelemetry")]
        if let Some(otel) = self.otel {
            otel.finish(_failure);
        }
    }
}

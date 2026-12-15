//! The same instruments as the OpenTelemetry metrics, recorded through the `metrics` facade, so
//! any recorder (Prometheus, StatsD, ...) can export them without OpenTelemetry. Nothing is
//! recorded until the application installs a recorder.

use std::time::Duration;

use metrics::{Label, counter, gauge, histogram};

use crate::domain::QueueCounts;
use crate::telemetry::conventions::{
    MESSAGING_SYSTEM, OTHER_ERROR, Operation, attr, metric, queue_job_states,
};

fn labels(operation: Operation, destination: Option<&str>, failed: bool) -> Vec<Label> {
    [
        Some(Label::new(
            attr::MESSAGING_SYSTEM,
            MESSAGING_SYSTEM,
        )),
        Some(Label::new(
            attr::OPERATION_NAME,
            operation.as_str(),
        )),
        destination.map(|name| Label::new(attr::DESTINATION_NAME, name.to_string())),
        failed.then(|| Label::new(attr::ERROR_TYPE, OTHER_ERROR)),
    ]
    .into_iter()
    .flatten()
    .collect()
}

/// A job-creating operation: its duration, and how many jobs it created.
pub(crate) fn sent(
    operation: Operation,
    destination: Option<&str>,
    sent: Option<usize>,
    elapsed: Duration,
) {
    let labels = labels(operation, destination, sent.is_none());
    histogram!(
        metric::OPERATION_DURATION,
        labels.clone()
    )
    .record(elapsed.as_secs_f64());
    if let Some(count) = sent.filter(|count| *count > 0) {
        counter!(metric::SENT_MESSAGES, labels).increment(u64::try_from(count).unwrap_or(u64::MAX));
    }
}

/// Jobs a worker or a fetch claimed.
pub(crate) fn consumed(destination: &str, count: usize) {
    if count > 0 {
        counter!(
            metric::CONSUMED_MESSAGES,
            labels(
                Operation::Receive,
                Some(destination),
                false
            )
        )
        .increment(u64::try_from(count).unwrap_or(u64::MAX));
    }
}

/// A batch a handler processed.
pub(crate) fn processed(destination: &str, elapsed: Duration, failed: bool) {
    histogram!(
        metric::PROCESS_DURATION,
        labels(
            Operation::Process,
            Some(destination),
            failed
        )
    )
    .record(elapsed.as_secs_f64());
}

/// A settle command.
pub(crate) fn settled(operation: Operation, destination: &str, elapsed: Duration, failed: bool) {
    histogram!(
        metric::OPERATION_DURATION,
        labels(operation, Some(destination), failed)
    )
    .record(elapsed.as_secs_f64());
}

/// The jobs of each queue by state, as of the last queue cache refresh.
pub(crate) fn queue_jobs(queue: &str, counts: &QueueCounts) {
    for (state, count) in queue_job_states(counts) {
        gauge!(
            metric::QUEUE_JOBS,
            attr::MESSAGING_SYSTEM => MESSAGING_SYSTEM,
            attr::DESTINATION_NAME => queue.to_string(),
            attr::JOB_STATE => state
        )
        .set(count as f64);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn labels_name_the_failure_only_when_there_is_one() {
        let ok = labels(Operation::Complete, Some("q"), false);
        assert_eq!(ok.len(), 3);
        let failed = labels(Operation::Complete, None, true);
        assert!(failed.iter().any(|label| label.key() == attr::ERROR_TYPE));
        assert!(
            !failed
                .iter()
                .any(|label| label.key() == attr::DESTINATION_NAME)
        );
    }
}

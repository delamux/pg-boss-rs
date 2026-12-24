use std::time::Duration;

use serde_json::Value;

use super::JobSignal;
use super::{
    Backoff, JobAttempt, JobId, JobState, PROGRESS_KEY, Progress, QueueName, QueuePolicy, Timestamp,
};
use crate::Payload;

/// A job fetched by a worker.
#[derive(Debug, Clone, PartialEq)]
pub struct Job {
    pub(crate) id: JobId,
    pub(crate) name: QueueName,
    pub(crate) data: Value,
    pub(crate) retry_count: u32,
    pub(crate) expire_in: Duration,
    pub(crate) heartbeat: Option<Duration>,
    pub(crate) group_id: Option<String>,
    pub(crate) group_tier: Option<String>,
    /// The trace context its send stored, when telemetry asked for it.
    pub(crate) trace_context: Option<Value>,
    pub(crate) signal: JobSignal,
}

impl Job {
    /// Job id.
    pub fn id(&self) -> JobId {
        self.id
    }

    /// Queue the job belongs to.
    pub fn name(&self) -> &QueueName {
        &self.name
    }

    /// Payload given when the job was sent. `Value::Null` when there was none.
    pub fn data(&self) -> &Payload {
        &self.data
    }

    /// How many times the job has been retried.
    pub fn retry_count(&self) -> u32 {
        self.retry_count
    }

    /// How long the worker may hold the job.
    pub fn expire_in(&self) -> Duration {
        self.expire_in
    }

    /// Heartbeat interval, when heartbeats are on.
    pub fn heartbeat(&self) -> Option<Duration> {
        self.heartbeat
    }

    /// Group id, when the job was sent with a group.
    pub fn group_id(&self) -> Option<&str> {
        self.group_id.as_deref()
    }

    /// Group tier, when the job's group has one.
    pub fn group_tier(&self) -> Option<&str> {
        self.group_tier.as_deref()
    }

    /// The signal that trips when the worker gives the job up: see [`JobSignal`].
    pub fn signal(&self) -> &JobSignal {
        &self.signal
    }

    /// The attempt this job was fetched as, for commands fenced to it.
    pub fn attempt(&self) -> JobAttempt {
        self.into()
    }
}

/// A job with everything pg-boss stores about it.
#[derive(Debug, Clone, PartialEq)]
pub struct JobDetails {
    pub(crate) job: Job,
    pub(crate) state: JobState,
    pub(crate) policy: Option<QueuePolicy>,
    pub(crate) priority: i32,
    pub(crate) retry_limit: u32,
    pub(crate) retry_delay: Duration,
    pub(crate) backoff: Backoff,
    pub(crate) start_after: Timestamp,
    pub(crate) started_on: Option<Timestamp>,
    pub(crate) singleton_key: Option<String>,
    pub(crate) singleton_on: Option<Timestamp>,
    pub(crate) delete_after: Duration,
    pub(crate) heartbeat_on: Option<Timestamp>,
    pub(crate) created_on: Timestamp,
    pub(crate) completed_on: Option<Timestamp>,
    pub(crate) keep_until: Timestamp,
    pub(crate) dead_letter: Option<QueueName>,
    pub(crate) output: Option<Value>,
    pub(crate) source: Option<JobSource>,
    pub(crate) blocked: bool,
    pub(crate) blocking: bool,
    pub(crate) pending_dependencies: u32,
}

/// The job a dead letter job was moved from.
#[derive(Debug, Clone, PartialEq)]
pub struct JobSource {
    pub(crate) name: String,
    pub(crate) id: JobId,
    pub(crate) retry_count: Option<u32>,
    pub(crate) output: Option<Value>,
}

impl JobSource {
    /// Queue of the original job.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Id of the original job.
    pub fn id(&self) -> JobId {
        self.id
    }

    /// Retries the original job had used.
    pub fn retry_count(&self) -> Option<u32> {
        self.retry_count
    }

    /// Last output of the original job.
    pub fn output(&self) -> Option<&Payload> {
        self.output.as_ref()
    }
}

impl JobDetails {
    /// The fields a worker gets.
    pub fn job(&self) -> &Job {
        &self.job
    }

    /// Lifecycle state.
    pub fn state(&self) -> JobState {
        self.state
    }

    /// Queue policy that applied when the job was sent.
    pub fn policy(&self) -> Option<QueuePolicy> {
        self.policy
    }

    /// Fetch priority.
    pub fn priority(&self) -> i32 {
        self.priority
    }

    /// Retries the job gets.
    pub fn retry_limit(&self) -> u32 {
        self.retry_limit
    }

    /// Delay before a retry.
    pub fn retry_delay(&self) -> Duration {
        self.retry_delay
    }

    /// How the retry delay grows.
    pub fn backoff(&self) -> Backoff {
        self.backoff
    }

    /// When the job becomes available.
    pub fn start_after(&self) -> Timestamp {
        self.start_after
    }

    /// When a worker last fetched the job.
    pub fn started_on(&self) -> Option<Timestamp> {
        self.started_on
    }

    /// Singleton key.
    pub fn singleton_key(&self) -> Option<&str> {
        self.singleton_key.as_deref()
    }

    /// Throttle slot the job was filed in. The column holds a UTC wall time without a zone; it
    /// is read as UTC.
    pub fn singleton_on(&self) -> Option<Timestamp> {
        self.singleton_on
    }

    /// How long the job is kept after it finishes.
    pub fn delete_after(&self) -> Duration {
        self.delete_after
    }

    /// Last heartbeat.
    pub fn heartbeat_on(&self) -> Option<Timestamp> {
        self.heartbeat_on
    }

    /// When the job was sent.
    pub fn created_on(&self) -> Timestamp {
        self.created_on
    }

    /// When the job finished.
    pub fn completed_on(&self) -> Option<Timestamp> {
        self.completed_on
    }

    /// Until when a waiting job is kept.
    pub fn keep_until(&self) -> Timestamp {
        self.keep_until
    }

    /// Dead letter queue of the job.
    pub fn dead_letter(&self) -> Option<&QueueName> {
        self.dead_letter.as_ref()
    }

    /// Output written when the job completed or failed.
    pub fn output(&self) -> Option<&Payload> {
        self.output.as_ref()
    }

    /// How far the job said it has come, while it runs: the `progress` key of its output,
    /// which settling the job replaces.
    pub fn progress(&self) -> Option<Progress> {
        self.output
            .as_ref()
            .and_then(|output| output.get(PROGRESS_KEY))
            .and_then(|stored| serde_json::from_value(stored.clone()).ok())
    }

    /// The job this one was moved from, for dead letter jobs.
    pub fn source(&self) -> Option<&JobSource> {
        self.source.as_ref()
    }

    /// Whether the job waits on parent jobs of a flow before it can run.
    pub fn blocked(&self) -> bool {
        self.blocked
    }

    /// Whether other jobs of a flow wait on this one.
    pub fn blocking(&self) -> bool {
        self.blocking
    }

    /// Parent jobs this one still waits on.
    pub fn pending_dependencies(&self) -> u32 {
        self.pending_dependencies
    }
}

/// Options of [`crate::PgBoss::complete_with`]: the output to store, and whether jobs that have
/// not started yet complete too.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CompleteOptions {
    pub(crate) output: Option<Payload>,
    pub(crate) include_queued: bool,
}

impl CompleteOptions {
    /// Stores `output` on the completed jobs. Defaults to none.
    #[must_use]
    pub fn output(mut self, output: impl Into<Payload>) -> Self {
        self.output = Some(output.into());
        self
    }

    /// Completes jobs that have not started yet too, releasing any dependency they wait on.
    #[must_use]
    pub fn include_queued(mut self) -> Self {
        self.include_queued = true;
        self
    }
}

/// Outcome of a command on a set of jobs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandResponse {
    /// Ids the command was given.
    pub jobs: Vec<JobId>,
    /// How many ids it was given.
    pub requested: usize,
    /// How many jobs it changed.
    pub affected: u64,
    /// The ids the statement actually settled, where it reports them: the subset of `jobs` that
    /// landed.
    pub settled: Option<Vec<JobId>>,
}

impl CommandResponse {
    pub(crate) fn new(jobs: &[JobId], affected: i64) -> Self {
        Self {
            jobs: jobs.to_vec(),
            requested: jobs.len(),
            affected: u64::try_from(affected).unwrap_or_default(),
            settled: None,
        }
    }

    /// A response that reports which ids the statement settled.
    pub(crate) fn settled(jobs: &[JobId], affected: i64, settled: Vec<JobId>) -> Self {
        Self {
            settled: Some(settled),
            ..Self::new(jobs, affected)
        }
    }

    /// The ids the command landed on: those it reports, or, when it reports none, every id given
    /// if it changed them all and none otherwise, since a short count cannot say which missed.
    pub(crate) fn landed(&self) -> Vec<JobId> {
        self.settled.clone().unwrap_or_else(|| {
            if self.affected < u64::try_from(self.requested).unwrap_or(u64::MAX) {
                return Vec::new();
            }
            self.jobs.clone()
        })
    }
}

pub(crate) fn output_value(output: Option<Value>) -> Option<Value> {
    output
        .filter(|value| !value.is_null())
        .map(|value| match value {
            Value::Object(_) => value,
            other => serde_json::json!({ "value": other }),
        })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn complete_options_carry_the_output_and_leave_queued_jobs_by_default() {
        let options = CompleteOptions::default().output(json!({"sent": 3}));
        assert_eq!(options.output, Some(json!({"sent": 3})));
        assert!(!options.include_queued);
    }

    #[test]
    fn complete_options_can_include_queued_jobs() {
        assert!(CompleteOptions::default().include_queued().include_queued);
    }

    #[test]
    fn output_keeps_objects_and_wraps_everything_else() {
        assert_eq!(
            output_value(Some(json!({"a": 1}))),
            Some(json!({"a": 1}))
        );
        assert_eq!(
            output_value(Some(json!(5))),
            Some(json!({"value": 5}))
        );
        assert_eq!(
            output_value(Some(json!([1]))),
            Some(json!({"value": [1]}))
        );
        assert_eq!(output_value(Some(Value::Null)), None);
        assert_eq!(output_value(None), None);
    }

    #[test]
    fn landed_reads_the_reported_ids_or_falls_back_to_the_count() {
        let ids = [JobId::random(), JobId::random()];
        assert_eq!(
            CommandResponse::settled(&ids, 1, vec![ids[1]]).landed(),
            vec![ids[1]]
        );
        assert_eq!(
            CommandResponse::new(&ids, 2).landed(),
            ids.to_vec()
        );
        assert!(CommandResponse::new(&ids, 1).landed().is_empty());
    }
}

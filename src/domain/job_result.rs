use std::{collections::HashMap, time::Duration};

use serde_json::{Value, json};

use super::{Job, JobId, output_value};

/// How a per-job handler settles one job of its batch.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum JobOutcome {
    /// Complete the job, storing the output if any.
    Completed(Option<Value>),
    /// Fail the job; it retries while it has retries left.
    Failed(Option<Value>),
    /// Fail the job for good and send it to its dead letter queue, whatever retries remain.
    DeadLetter(Option<Value>),
    /// Put the job back to wait for a service without spending a retry, as an
    /// [`Unavailable`](crate::Unavailable) error does for a whole batch.
    Postponed {
        /// The output to store, such as why it waits.
        output: Option<Value>,
        /// How long it waits; the queue's retry delay and backoff when `None`.
        retry_after: Option<Duration>,
    },
}

/// One job's outcome, as a per-job handler returns it.
#[derive(Debug, Clone, PartialEq)]
pub struct JobResult {
    /// The job it settles; ids not in the batch are ignored.
    pub id: JobId,
    /// What happens to it.
    pub outcome: JobOutcome,
}

impl JobResult {
    /// Completes the job.
    pub fn completed(id: JobId, output: impl Into<Option<Value>>) -> Self {
        Self {
            id,
            outcome: JobOutcome::Completed(output.into()),
        }
    }

    /// Fails the job.
    pub fn failed(id: JobId, output: impl Into<Option<Value>>) -> Self {
        Self {
            id,
            outcome: JobOutcome::Failed(output.into()),
        }
    }

    /// Fails the job for good into its dead letter queue.
    pub fn dead_letter(id: JobId, output: impl Into<Option<Value>>) -> Self {
        Self {
            id,
            outcome: JobOutcome::DeadLetter(output.into()),
        }
    }

    /// Puts the job back to wait for a service without spending a retry, for `retry_after` or
    /// the queue's retry delay. It still expires when its retention runs out.
    pub fn postponed(
        id: JobId,
        output: impl Into<Option<Value>>,
        retry_after: Option<Duration>,
    ) -> Self {
        Self {
            id,
            outcome: JobOutcome::Postponed {
                output: output.into(),
                retry_after,
            },
        }
    }
}

/// A batch split by outcome, each entry the `{id, output}` the settle statements read.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Settlement {
    pub(crate) completed: Vec<Value>,
    pub(crate) failed: Vec<Value>,
    pub(crate) dead_lettered: Vec<Value>,
    pub(crate) postponed: Vec<Value>,
}

impl Settlement {
    /// Every batch job gets the outcome the handler gave it, the last one when it gave several;
    /// jobs it left out fail with an error saying so.
    pub(crate) fn of(jobs: &[Job], results: Vec<JobResult>) -> Self {
        let outcomes: HashMap<JobId, JobOutcome> = results
            .into_iter()
            .map(|result| (result.id, result.outcome))
            .collect();
        let missing = || {
            JobOutcome::Failed(Some(
                json!({"name": "Error", "message": "no disposition returned by handler"}),
            ))
        };
        jobs.iter().fold(
            Self::default(),
            |mut settlement, job| {
                let entry =
                    |output: Option<Value>| json!({"id": job.id(), "retry_count": job.retry_count(), "output": output_value(output)});
                match outcomes.get(&job.id()).cloned().unwrap_or_else(missing) {
                    JobOutcome::Completed(output) => settlement.completed.push(entry(output)),
                    JobOutcome::Failed(output) => settlement.failed.push(entry(output)),
                    JobOutcome::DeadLetter(output) => settlement.dead_lettered.push(entry(output)),
                    JobOutcome::Postponed { output, retry_after } => {
                        let mut waiting = entry(output);
                        waiting["retry_after"] = json!(retry_after.map(|delay| delay.as_secs_f64()));
                        settlement.postponed.push(waiting);
                    }
                }
                settlement
            },
        )
    }

    /// Jobs this settlement fails, dead-lettered or not.
    pub(crate) fn failures(&self) -> usize {
        self.failed.len() + self.dead_lettered.len()
    }
}

use std::collections::HashMap;

use serde_json::{Value, json};
use uuid::Uuid;

use super::{Job, output_value};

/// How a per-job handler settles one job of its batch.
#[derive(Debug, Clone, PartialEq)]
pub enum JobOutcome {
    /// Complete the job, storing the output if any.
    Completed(Option<Value>),
    /// Fail the job; it retries while it has retries left.
    Failed(Option<Value>),
    /// Fail the job for good and send it to its dead letter queue, whatever retries remain.
    DeadLetter(Option<Value>),
}

/// One job's outcome, as a per-job handler returns it.
#[derive(Debug, Clone, PartialEq)]
pub struct JobResult {
    /// The job it settles; ids not in the batch are ignored.
    pub id: Uuid,
    /// What happens to it.
    pub outcome: JobOutcome,
}

impl JobResult {
    /// Completes the job.
    pub fn completed(id: Uuid, output: impl Into<Option<Value>>) -> Self {
        Self {
            id,
            outcome: JobOutcome::Completed(output.into()),
        }
    }

    /// Fails the job.
    pub fn failed(id: Uuid, output: impl Into<Option<Value>>) -> Self {
        Self {
            id,
            outcome: JobOutcome::Failed(output.into()),
        }
    }

    /// Fails the job for good into its dead letter queue.
    pub fn dead_letter(id: Uuid, output: impl Into<Option<Value>>) -> Self {
        Self {
            id,
            outcome: JobOutcome::DeadLetter(output.into()),
        }
    }
}

/// A batch split by outcome, each entry the `{id, output}` the settle statements read.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Settlement {
    pub(crate) completed: Vec<Value>,
    pub(crate) failed: Vec<Value>,
    pub(crate) dead_lettered: Vec<Value>,
}

impl Settlement {
    /// Every batch job gets the outcome the handler gave it, the last one when it gave several;
    /// jobs it left out fail with an error saying so.
    pub(crate) fn of(jobs: &[Job], results: Vec<JobResult>) -> Self {
        let outcomes: HashMap<Uuid, JobOutcome> = results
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

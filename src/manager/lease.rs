//! Job leases: fetched jobs that fail at once, instead of waiting to expire, when dropped unsettled.

use std::fmt;

use serde_json::json;

use crate::{
    Error, Payload, PgBoss,
    domain::{CommandResponse, FetchOptions, Job, JobAttempt, QueueName},
    events::EventSource,
    plans::jobs as plan,
    rt,
};

/// The name the failure output of a job whose lease was dropped carries.
const LEASE_DROPPED: &str = "LeaseDropped";

impl PgBoss {
    /// Fetches like [`PgBoss::fetch`], handing each job out in a [`JobLease`]: a job whose lease
    /// is dropped before it is settled fails at once instead of staying active until it expires.
    pub async fn lease(&self, name: &str, options: FetchOptions) -> Result<Vec<JobLease>, Error> {
        let jobs = self.fetch(name, options).await?;
        Ok(jobs
            .into_iter()
            .map(|job| JobLease::new(self.clone(), job))
            .collect())
    }

    async fn release_attempt(
        &self,
        name: &QueueName,
        attempt: JobAttempt,
    ) -> Result<CommandResponse, Error> {
        let queue = self.queue_for(name.as_str()).await?;
        let sql = plan::release_jobs(self.schema(), queue.table());
        let response = self
            .settle_command(
                &mut self.pool(),
                sql,
                &queue,
                &attempt.into(),
                None,
            )
            .await?;
        self.wake_workers(queue.name());
        Ok(response)
    }
}

/// A fetched job that is failed as soon as it is dropped without [`JobLease::complete`],
/// [`JobLease::fail`], [`JobLease::release`] or [`JobLease::into_job`].
///
/// That failure spends a retry, as an expiration would, and carries a `LeaseDropped` output. It is
/// fenced by the fetched attempt, so a job settled some other way is left alone. A lease dropped
/// outside the async runtime cannot fail its job, which then expires as usual.
#[must_use = "a lease dropped unsettled fails its job"]
pub struct JobLease {
    job: Job,
    guard: Guard,
}

impl JobLease {
    fn new(boss: PgBoss, job: Job) -> Self {
        let guard = Guard {
            boss,
            name: job.name().clone(),
            attempt: job.attempt(),
            armed: true,
        };
        Self { job, guard }
    }

    /// The leased job.
    pub fn job(&self) -> &Job {
        &self.job
    }

    /// Completes the job, storing `output` on it. If completing fails with an error, the job is
    /// failed as a dropped lease's would be.
    pub async fn complete(
        self,
        output: impl Into<Option<Payload>>,
    ) -> Result<CommandResponse, Error> {
        let response = self
            .guard
            .boss
            .complete(
                self.job.name().as_str(),
                self.job.attempt(),
                output,
            )
            .await?;
        self.guard.disarm();
        Ok(response)
    }

    /// Fails the job, storing `output` on it; it is retried if it has retries left.
    pub async fn fail(self, output: impl Into<Option<Payload>>) -> Result<CommandResponse, Error> {
        let response = self
            .guard
            .boss
            .fail(
                self.job.name().as_str(),
                self.job.attempt(),
                output,
            )
            .await?;
        self.guard.disarm();
        Ok(response)
    }

    /// Puts the job back in its queue without spending a retry, as if it had never been fetched:
    /// for a job given up on purpose, such as at shutdown. A job settled some other way is left
    /// alone. If releasing fails with an error, the job is failed as a dropped lease's would be.
    pub async fn release(self) -> Result<CommandResponse, Error> {
        let response = self
            .guard
            .boss
            .release_attempt(self.job.name(), self.job.attempt())
            .await?;
        self.guard.disarm();
        Ok(response)
    }

    /// Ends the lease without settling the job, which stays active until it is settled by other
    /// means or expires.
    pub fn into_job(self) -> Job {
        self.guard.disarm();
        self.job
    }
}

impl fmt::Debug for JobLease {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("JobLease")
            .field("job", &self.job)
            .finish_non_exhaustive()
    }
}

struct Guard {
    boss: PgBoss,
    name: QueueName,
    attempt: JobAttempt,
    armed: bool,
}

impl Guard {
    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let boss = self.boss.clone();
        let name = self.name.clone();
        let attempt = self.attempt;
        let output = json!({"name": LEASE_DROPPED, "message": "job lease dropped unsettled"});
        let failing = rt::try_spawn(async move {
            if let Err(error) = boss.fail(name.as_str(), attempt, Some(output)).await {
                boss.event_bus().error(EventSource::Lease, &error);
            }
        });
        if failing.is_none() {
            tracing::warn!(
                queue = %self.name,
                job = %self.attempt.id,
                "job lease dropped unsettled outside a runtime; the job stays active until it expires"
            );
        }
    }
}

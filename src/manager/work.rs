use std::{future::Future, sync::Arc, time::Duration};

use serde_json::Value;
use uuid::Uuid;

use crate::{
    CommandResponse, Error, PgBoss,
    db::safe,
    domain::{Job, JobRefs, JobResult, QueueName, Settlement, WorkOptions},
    plans::jobs::{self as plan, FailMode},
    telemetry::Operation,
    worker::{Handler, HandlerError, Reply, WorkerHandle},
};

impl PgBoss {
    /// Starts workers that fetch jobs from a queue and run `handler` on each batch.
    ///
    /// When the handler returns `Ok`, its jobs are completed; a single job stores the value as
    /// its output. When it returns `Err`, panics, or runs past the jobs' expiration, they are
    /// failed. Returns an id for [`PgBoss::off_work_by_id`].
    pub async fn work<H, Fut>(
        &self,
        name: &str,
        options: WorkOptions,
        handler: H,
    ) -> Result<Uuid, Error>
    where
        H: Fn(Vec<Job>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, HandlerError>> + Send + 'static,
    {
        let handler = Arc::new(handler);
        self.start_worker(
            name,
            options,
            Arc::new(move |jobs| {
                let reply = handler(jobs);
                Box::pin(async move { reply.await.map(Reply::Batch) })
            }),
        )
    }

    /// Like [`PgBoss::work`], but the handler settles each job of its batch on its own:
    /// completed, failed, or dead-lettered, each with its own output. Jobs it leaves out fail.
    pub async fn work_per_job<H, Fut>(
        &self,
        name: &str,
        options: WorkOptions,
        handler: H,
    ) -> Result<Uuid, Error>
    where
        H: Fn(Vec<Job>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Vec<JobResult>, HandlerError>> + Send + 'static,
    {
        let handler = Arc::new(handler);
        self.start_worker(
            name,
            options,
            Arc::new(move |jobs| {
                let reply = handler(jobs);
                Box::pin(async move { reply.await.map(Reply::PerJob) })
            }),
        )
    }

    pub(crate) fn start_worker(
        &self,
        name: &str,
        options: WorkOptions,
        handler: Handler,
    ) -> Result<Uuid, Error> {
        let name = QueueName::try_from(name)?;
        if self.is_stopped() {
            return Err(Error::Stopped);
        }
        let worker = WorkerHandle::spawn(self, name, options, handler);
        let id = worker.id;
        self.add_worker(worker);
        Ok(id)
    }

    /// Settles a per-job batch: one statement per kind of outcome.
    pub(crate) async fn settle_per_job(
        &self,
        name: &QueueName,
        settlement: Settlement,
    ) -> Result<(), Error> {
        let queue = self.queue_cache(name).await?;
        let statements = [
            (
                Operation::Complete,
                plan::complete_jobs_with_outputs(self.schema(), queue.table()),
                settlement.completed,
            ),
            (
                Operation::Fail,
                plan::fail_jobs_with_outputs(
                    self.schema(),
                    queue.table(),
                    FailMode::Retry,
                ),
                settlement.failed,
            ),
            (
                Operation::Fail,
                plan::fail_jobs_with_outputs(
                    self.schema(),
                    queue.table(),
                    FailMode::Terminal,
                ),
                settlement.dead_lettered,
            ),
        ];
        for (operation, sql, entries) in statements
            .into_iter()
            .filter(|(_, _, entries)| !entries.is_empty())
        {
            let ids: Vec<Uuid> = entries
                .iter()
                .filter_map(|entry| entry.get("id").and_then(Value::as_str))
                .filter_map(|id| id.parse().ok())
                .collect();
            self.telemetry()
                .settle(
                    operation,
                    queue.name().as_str(),
                    &ids,
                    || async {
                        sqlx::query(safe(sql))
                            .bind(queue.name().as_str())
                            .bind(Value::Array(entries).to_string())
                            .execute(self.pool())
                            .await
                            .map_err(Error::from)
                    },
                )
                .await?;
        }
        Ok(())
    }

    /// Stops every worker of a queue, waiting for the batches they are handling to settle.
    pub async fn off_work(&self, name: &str) -> Result<(), Error> {
        let name = QueueName::try_from(name)?;
        for worker in self.take_workers(|worker| worker.name == name) {
            worker.stop(self).await;
        }
        Ok(())
    }

    /// Stops the workers one `work` call started.
    pub async fn off_work_by_id(&self, id: Uuid) {
        for worker in self.take_workers(|worker| worker.id == id) {
            worker.stop(self).await;
        }
    }

    /// Wakes the local workers of a queue so they fetch now instead of at their next poll.
    pub fn notify_worker(&self, name: &str) -> Result<(), Error> {
        let name = QueueName::try_from(name)?;
        self.wake_workers(&name);
        Ok(())
    }

    /// Refreshes the heartbeat of active jobs, so the supervisor does not fail them. Given
    /// [`Job`]s or attempts, it only refreshes jobs still active under the attempt that was
    /// fetched, and `settled` tells which.
    pub async fn touch(
        &self,
        name: &str,
        jobs: impl Into<JobRefs>,
    ) -> Result<CommandResponse, Error> {
        let jobs = jobs.into();
        let name = QueueName::try_from(name)?;
        let queue = self.queue_cache(&name).await?;
        let sql = plan::touch_jobs(
            self.schema(),
            queue.table(),
            jobs.fence().is_some(),
        );
        self.settle_command(sql, &queue, &jobs, None).await
    }

    pub(crate) async fn next_deferred_delay(&self, name: &QueueName) -> Option<Duration> {
        let queue = self.cached_queue(name)?;
        let found: Result<Option<i64>, sqlx::Error> = sqlx::query_scalar(safe(
            plan::next_deferred_delay(self.schema(), queue.table()),
        ))
        .bind(name.as_str())
        .fetch_one(self.pool())
        .await;
        found
            .inspect_err(
                |error| tracing::error!(%error, queue = %name, "next deferred job lookup failed"),
            )
            .ok()
            .flatten()
            .and_then(|millis| u64::try_from(millis).ok())
            .map(Duration::from_millis)
    }
}

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::{
    Error, PgBoss,
    db::safe,
    domain::{
        FindJobs, JobDetails, JobTarget, JobUpdate, Queue, QueueName, QueuePolicy, UpsertResult,
    },
    plans::{
        jobs::{DETAIL_COLUMNS, JOB_COLUMNS, insert_jobs_marked},
        update as plan,
    },
    rows::JobDetailsRow,
    telemetry::{Attempted, Operation, conventions::attach_carrier},
};

impl PgBoss {
    /// Edits waiting jobs in place. Returns the ids it changed, none when nothing matched or the
    /// jobs already started.
    pub async fn update(
        &self,
        name: &str,
        target: JobTarget,
        changes: JobUpdate,
    ) -> Result<Vec<Uuid>, Error> {
        let queue = self.queue_named(name).await?;
        let ids = self.run_update(&queue, &target, &changes).await?;
        if !ids.is_empty() {
            self.wake_workers(queue.name());
        }
        Ok(ids)
    }

    /// Edits the waiting jobs `target` names, or sends a new job with the changes when none match.
    pub async fn upsert(
        &self,
        name: &str,
        target: JobTarget,
        changes: JobUpdate,
    ) -> Result<UpsertResult, Error> {
        let queue = self.queue_named(name).await?;
        if queue.policy() == QueuePolicy::KeyStrictFifo && !target.by_key() {
            return Err(Error::InvalidOption {
                option: "singleton_key",
                rule: "required by key_strict_fifo queues",
            });
        }
        self.telemetry()
            .send(
                Operation::Upsert,
                Some(queue.name().as_str()),
                Attempted::Counted(|result: &UpsertResult| result.inserted),
                |result: &UpsertResult| result.jobs.clone(),
                |carrier| self.run_upsert(&queue, &target, &changes, carrier),
            )
            .await
    }

    async fn run_upsert(
        &self,
        queue: &Queue,
        target: &JobTarget,
        changes: &JobUpdate,
        carrier: Option<serde_json::Value>,
    ) -> Result<UpsertResult, Error> {
        let updated = self.run_update(queue, target, changes).await?;
        if !updated.is_empty() {
            return Ok(upserted(updated, 0));
        }
        let sql = insert_jobs_marked(
            self.schema(),
            queue.table(),
            queue.name(),
            queue.notify(),
            target.by_key(),
        );
        let mut payload = serde_json::Value::Array(vec![changes.payload(target)]);
        attach_carrier(&mut payload, carrier.as_ref());
        let inserted: Vec<Uuid> = sqlx::query_scalar(safe(sql))
            .bind(payload.to_string())
            .fetch_all(self.pool())
            .await?;
        let result = match inserted.is_empty() {
            false => upserted(inserted, 1),
            true => upserted(
                self.run_update(queue, target, changes).await?,
                0,
            ),
        };
        self.wake_workers(queue.name());
        Ok(result)
    }

    /// Puts jobs back to created, as if no worker had fetched them.
    pub async fn restore(&self, name: &str, ids: &[Uuid]) -> Result<(), Error> {
        let queue = self.queue_named(name).await?;
        sqlx::query(safe(plan::restore_jobs(
            self.schema(),
            queue.table(),
        )))
        .bind(queue.name().as_str())
        .bind(ids)
        .execute(self.pool())
        .await?;
        self.wake_workers(queue.name());
        Ok(())
    }

    /// Lists a queue's jobs, oldest first, with every stored field.
    pub async fn find_jobs(&self, name: &str, filters: FindJobs) -> Result<Vec<JobDetails>, Error> {
        let queue = self.queue_named(name).await?;
        let anchor = match filters.after {
            None => None,
            Some(after) => Some(self.find_anchor(&queue, after).await?),
        };
        let columns = format!("{JOB_COLUMNS}, {DETAIL_COLUMNS}");
        sqlx::query_as::<_, JobDetailsRow>(safe(plan::find_jobs(
            self.schema(),
            queue.table(),
            &columns,
        )))
        .bind(queue.name().as_str())
        .bind(filters.id)
        .bind(filters.key)
        .bind(filters.data)
        .bind(filters.queued)
        .bind(anchor)
        .bind(filters.after)
        .bind(i64::from(filters.limit))
        .fetch_all(self.pool())
        .await?
        .into_iter()
        .map(JobDetails::try_from)
        .collect()
    }

    /// Whether the pg-boss schema is installed.
    pub async fn is_installed(&self) -> Result<bool, Error> {
        self.schema_version().await.map(|version| version.is_some())
    }

    /// The installed schema version, if the schema is installed.
    pub async fn schema_version(&self) -> Result<Option<i32>, Error> {
        crate::contractor::installed_version(self.db(), self.schema()).await
    }

    async fn queue_named(&self, name: &str) -> Result<Queue, Error> {
        let name = QueueName::try_from(name)?;
        self.queue_cache(&name).await
    }

    async fn run_update(
        &self,
        queue: &Queue,
        target: &JobTarget,
        changes: &JobUpdate,
    ) -> Result<Vec<Uuid>, Error> {
        let sql = plan::update_jobs(
            self.schema(),
            queue.table(),
            queue.name(),
            target,
        );
        sqlx::query_scalar(safe(sql))
            .bind(changes.payload(target).to_string())
            .fetch_all(self.pool())
            .await
            .map_err(Error::from)
    }

    async fn find_anchor(&self, queue: &Queue, after: Uuid) -> Result<DateTime<Utc>, Error> {
        sqlx::query_scalar(safe(plan::find_anchor(
            self.schema(),
            queue.table(),
        )))
        .bind(queue.name().as_str())
        .bind(after)
        .fetch_optional(self.pool())
        .await?
        .ok_or(Error::InvalidOption {
            option: "after",
            rule: "must name a job that still exists",
        })
    }
}

fn upserted(jobs: Vec<Uuid>, inserted: usize) -> UpsertResult {
    let count = jobs.len();
    UpsertResult {
        jobs,
        updated: if inserted == 0 { count } else { 0 },
        inserted: if inserted == 0 { 0 } else { count },
    }
}

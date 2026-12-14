use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::{
    Error, PgBoss,
    db::{Db, safe},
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

/// Attempts an upsert gets when a serializable database refuses its transaction.
const UPSERT_ATTEMPTS: u32 = 3;
/// SQLSTATE serialization_failure.
const SERIALIZATION_FAILURE: &str = "40001";

impl PgBoss {
    /// Edits waiting jobs in place. Returns the ids it changed, none when nothing matched or the
    /// jobs already started.
    pub async fn update(
        &self,
        name: &str,
        target: JobTarget,
        changes: JobUpdate,
    ) -> Result<Vec<Uuid>, Error> {
        self.update_on(
            &mut self.pool(),
            name,
            &target,
            &changes,
        )
        .await
    }

    pub(crate) async fn update_on(
        &self,
        db: &mut impl Db,
        name: &str,
        target: &JobTarget,
        changes: &JobUpdate,
    ) -> Result<Vec<Uuid>, Error> {
        let queue = self.queue_named(name).await?;
        let ids = run_update(
            db.exec(),
            self.schema(),
            &queue,
            target,
            changes,
        )
        .await?;
        if !ids.is_empty() && db.autocommits() {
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
        self.upsert_with(name, &target, &changes, None).await
    }

    /// Upserts in its own transaction when `connection` is `None`; otherwise runs inline on the
    /// caller's connection, once, as upstream does with `db`.
    pub(crate) async fn upsert_with(
        &self,
        name: &str,
        target: &JobTarget,
        changes: &JobUpdate,
        connection: Option<&mut sqlx::PgConnection>,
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
                |carrier| {
                    let queue = &queue;
                    async move {
                        match connection {
                            Some(connection) => {
                                self.upsert_inline(
                                    connection,
                                    queue,
                                    target,
                                    changes,
                                    carrier.as_ref(),
                                )
                                .await
                            }
                            None => self.run_upsert(queue, target, changes, carrier).await,
                        }
                    }
                },
            )
            .await
    }

    /// Runs the upsert in a transaction of its own, again when a serializable database refused it
    /// (two upserts of one key that both missed), up to [`UPSERT_ATTEMPTS`] times.
    async fn run_upsert(
        &self,
        queue: &Queue,
        target: &JobTarget,
        changes: &JobUpdate,
        carrier: Option<serde_json::Value>,
    ) -> Result<UpsertResult, Error> {
        let mut attempt = 1;
        let result = loop {
            match self
                .upsert_once(queue, target, changes, carrier.as_ref())
                .await
            {
                Err(error) if is_serialization_failure(&error) && attempt < UPSERT_ATTEMPTS => {
                    attempt += 1;
                }
                outcome => break outcome?,
            }
        };
        self.wake_workers(queue.name());
        Ok(result)
    }

    /// Edits the target in one transaction, inserting the job when nothing matched, and editing
    /// the job a concurrent send won the insert with when the insert was skipped.
    async fn upsert_once(
        &self,
        queue: &Queue,
        target: &JobTarget,
        changes: &JobUpdate,
        carrier: Option<&serde_json::Value>,
    ) -> Result<UpsertResult, Error> {
        let mut transaction = self.pool().begin().await?;
        let result = self
            .upsert_inline(
                &mut transaction,
                queue,
                target,
                changes,
                carrier,
            )
            .await?;
        transaction.commit().await?;
        Ok(result)
    }

    /// The upsert's statements on one connection, with no transaction of their own.
    async fn upsert_inline(
        &self,
        connection: &mut sqlx::PgConnection,
        queue: &Queue,
        target: &JobTarget,
        changes: &JobUpdate,
        carrier: Option<&serde_json::Value>,
    ) -> Result<UpsertResult, Error> {
        let updated = run_update(
            &mut *connection,
            self.schema(),
            queue,
            target,
            changes,
        )
        .await?;
        let result = match updated.is_empty() {
            false => upserted(updated, 0),
            true => {
                let sql = insert_jobs_marked(
                    self.schema(),
                    queue.table(),
                    queue.name(),
                    queue.notify(),
                    target.by_key(),
                );
                let mut payload = serde_json::Value::Array(vec![changes.payload(target)]);
                attach_carrier(&mut payload, carrier);
                let inserted: Vec<Uuid> = sqlx::query_scalar(safe(sql))
                    .bind(payload.to_string())
                    .fetch_all(&mut *connection)
                    .await?;
                match inserted.is_empty() {
                    false => upserted(inserted, 1),
                    true => upserted(
                        run_update(
                            &mut *connection,
                            self.schema(),
                            queue,
                            target,
                            changes,
                        )
                        .await?,
                        0,
                    ),
                }
            }
        };
        Ok(result)
    }

    /// Puts jobs back to created, as if no worker had fetched them.
    pub async fn restore(&self, name: &str, ids: &[Uuid]) -> Result<(), Error> {
        self.restore_on(&mut self.pool(), name, ids).await
    }

    pub(crate) async fn restore_on(
        &self,
        db: &mut impl Db,
        name: &str,
        ids: &[Uuid],
    ) -> Result<(), Error> {
        let queue = self.queue_named(name).await?;
        sqlx::query(safe(plan::restore_jobs(
            self.schema(),
            queue.table(),
        )))
        .bind(queue.name().as_str())
        .bind(ids)
        .execute(db.exec())
        .await?;
        if db.autocommits() {
            self.wake_workers(queue.name());
        }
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

/// Edits the waiting jobs `target` names through `executor`, notifying when the queue asks for it.
async fn run_update<'c>(
    executor: impl sqlx::PgExecutor<'c>,
    schema: &crate::SchemaName,
    queue: &Queue,
    target: &JobTarget,
    changes: &JobUpdate,
) -> Result<Vec<Uuid>, Error> {
    let sql = plan::update_jobs(
        schema,
        queue.table(),
        queue.name(),
        target,
        queue.notify(),
    );
    sqlx::query_scalar(safe(sql))
        .bind(changes.payload(target).to_string())
        .fetch_all(executor)
        .await
        .map_err(Error::from)
}

/// Whether a serializable transaction was refused and may simply run again.
fn is_serialization_failure(error: &Error) -> bool {
    match error {
        Error::Database(sqlx::Error::Database(database)) => {
            database.code().as_deref() == Some(SERIALIZATION_FAILURE)
        }
        _ => false,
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

use std::time::Duration;

use sqlx::Row;
use uuid::Uuid;

use crate::{
    Error, PgBoss,
    db::safe,
    domain::{Patch, Queue, QueueName, QueueOptions, UpdateQueueOptions},
    plans::{
        job_table::BASE_JOB_TABLE,
        queue::{self as plan, JobSelection, ZeroedQueues},
    },
    rows::QueueRow,
};

const DELETE_QUEUE_ATTEMPTS: u32 = 12;
const DELETE_QUEUE_MAX_DELAY_MS: u64 = 400;
const LOCK_NOT_AVAILABLE: &str = "55P03";

#[derive(Debug, Default)]
struct QueueFilter {
    names: Option<Vec<String>>,
    after: Option<String>,
    limit: Option<i64>,
}

impl PgBoss {
    /// Creates a queue. Does nothing when a queue with this name already exists.
    pub async fn create_queue(&self, name: &str, options: QueueOptions) -> Result<(), Error> {
        let name = QueueName::try_from(name)?;
        if let Some(dead_letter) = options.settings().dead_letter.as_ref() {
            self.assert_valid_dead_letter(&name, dead_letter).await?;
        }
        self.db()
            .execute_script(plan::create_queue(
                self.schema(),
                &name,
                &options,
            ))
            .await?;
        self.reload_queue_cache(&name).await
    }

    /// Returns the queue with this name, if it exists.
    pub async fn get_queue(&self, name: &str) -> Result<Option<Queue>, Error> {
        let name = QueueName::try_from(name)?;
        self.find_queue(&name).await
    }

    /// Returns every queue, ordered by name.
    pub async fn get_queues(&self) -> Result<Vec<Queue>, Error> {
        self.query_queues(QueueFilter::default()).await
    }

    /// Returns the queues with these names that exist, ordered by name.
    pub async fn get_queues_by_name(&self, names: &[&str]) -> Result<Vec<Queue>, Error> {
        let names = names
            .iter()
            .map(|name| QueueName::try_from(*name).map(|name| name.to_string()))
            .collect::<Result<Vec<_>, _>>()?;
        self.query_queues(QueueFilter {
            names: Some(names),
            ..QueueFilter::default()
        })
        .await
    }

    /// Returns up to `limit` queues whose names sort after `after`, ordered by name.
    pub async fn get_queues_page(
        &self,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Queue>, Error> {
        let after = after.map(QueueName::try_from).transpose()?;
        self.query_queues(QueueFilter {
            names: None,
            after: after.map(|name| name.to_string()),
            limit: Some(i64::from(limit)),
        })
        .await
    }

    /// Changes the settings of a queue.
    pub async fn update_queue(&self, name: &str, options: UpdateQueueOptions) -> Result<(), Error> {
        let name = QueueName::try_from(name)?;
        if let Patch::Set(dead_letter) = options.dead_letter() {
            self.assert_valid_dead_letter(&name, dead_letter).await?;
        }
        sqlx::query(safe(plan::update_queue(self.schema())))
            .bind(name.as_str())
            .bind(plan::update_payload(&options))
            .execute(self.db().pool())
            .await?;
        self.reload_queue_cache(&name).await
    }

    /// Keeps workers from fetching jobs from a queue until it is resumed.
    pub async fn pause_queue(&self, name: &str) -> Result<(), Error> {
        let name = QueueName::try_from(name)?;
        sqlx::query(safe(plan::pause_queue(self.schema())))
            .bind(name.as_str())
            .fetch_optional(self.db().pool())
            .await?
            .map(drop)
            .ok_or_else(|| Error::QueueNotFound(name.to_string()))
    }

    /// Lets workers fetch jobs from a paused queue again.
    pub async fn resume_queue(&self, name: &str) -> Result<(), Error> {
        let name = QueueName::try_from(name)?;
        let notify: bool = sqlx::query_scalar(safe(plan::resume_queue(self.schema())))
            .bind(name.as_str())
            .fetch_optional(self.db().pool())
            .await?
            .ok_or_else(|| Error::QueueNotFound(name.to_string()))?;
        if notify {
            self.notify_queue(&name).await?;
        }
        self.wake_workers(&name);
        Ok(())
    }

    /// Deletes a queue and its jobs. Does nothing when the queue does not exist.
    pub async fn delete_queue(&self, name: &str) -> Result<(), Error> {
        let name = QueueName::try_from(name)?;
        let Some(queue) = self.find_queue(&name).await? else {
            return Ok(());
        };
        if !queue.partition() {
            self.assert_not_a_dead_letter(&name).await?;
            self.delete_in_batches(&queue, JobSelection::All).await?;
        }
        self.delete_queue_with_retries(&name).await?;
        self.evict_queue_cache(&name);
        Ok(())
    }

    /// Deletes the jobs of a queue that have not started yet. Returns how many were deleted.
    pub async fn delete_queued_jobs(&self, name: &str) -> Result<u64, Error> {
        self.delete_jobs_of(name, JobSelection::Queued).await
    }

    /// Deletes the finished jobs a queue keeps. Returns how many were deleted.
    pub async fn delete_stored_jobs(&self, name: &str) -> Result<u64, Error> {
        self.delete_jobs_of(name, JobSelection::Stored).await
    }

    /// Deletes every job of a queue. Returns how many were deleted, or `None` for a partitioned
    /// queue, whose table is truncated instead and leaves nothing to count.
    pub async fn delete_all_jobs(&self, name: &str) -> Result<Option<u64>, Error> {
        let name = QueueName::try_from(name)?;
        let queue = self.queue_cache(&name).await?;
        if !queue.partition() {
            return self
                .delete_in_batches(&queue, JobSelection::All)
                .await
                .map(Some);
        }
        self.truncate_jobs(queue.table(), Some(&name)).await
    }

    /// Deletes every job of every queue by truncating the job tables, and zeroes the queues'
    /// cached counts.
    pub async fn delete_every_job(&self) -> Result<(), Error> {
        self.truncate_jobs(BASE_JOB_TABLE, None).await.map(drop)
    }

    /// Truncates a job table and zeroes the counts of the queue it holds, or of every queue.
    async fn truncate_jobs(
        &self,
        table: &str,
        queue: Option<&QueueName>,
    ) -> Result<Option<u64>, Error> {
        let schema = self.schema();
        sqlx::query(safe(plan::truncate_table(
            schema, table,
        )))
        .execute(self.db().pool())
        .await?;
        let zero = match queue {
            Some(name) => sqlx::query(safe(plan::zero_queue_stats(
                schema,
                ZeroedQueues::One,
            )))
            .bind(name.as_str()),
            None => sqlx::query(safe(plan::zero_queue_stats(
                schema,
                ZeroedQueues::All,
            ))),
        };
        zero.execute(self.db().pool()).await?;
        Ok(None)
    }

    pub(crate) async fn queue_cache(&self, name: &QueueName) -> Result<Queue, Error> {
        if let Some(queue) = self.cached_queue(name) {
            return Ok(queue);
        }
        let queue = self
            .find_queue(name)
            .await?
            .ok_or_else(|| Error::QueueNotFound(name.to_string()))?;
        self.cache_queue(queue.clone());
        Ok(queue)
    }

    pub(crate) async fn reload_queue_cache(&self, name: &QueueName) -> Result<(), Error> {
        match self.find_queue(name).await? {
            Some(queue) => self.cache_queue(queue),
            None => self.evict_queue_cache(name),
        }
        Ok(())
    }

    pub(crate) async fn refresh_queue_cache(&self) -> Result<(), Error> {
        let queues = self.get_queues().await?;
        self.telemetry().observe_queues(&queues);
        self.replace_queue_cache(queues);
        Ok(())
    }

    async fn find_queue(&self, name: &QueueName) -> Result<Option<Queue>, Error> {
        let mut queues = self
            .query_queues(QueueFilter {
                names: Some(vec![name.to_string()]),
                ..QueueFilter::default()
            })
            .await?;
        Ok(queues.pop())
    }

    async fn query_queues(&self, filter: QueueFilter) -> Result<Vec<Queue>, Error> {
        sqlx::query_as::<_, QueueRow>(safe(plan::get_queues(self.schema())))
            .bind(filter.names)
            .bind(filter.after)
            .bind(filter.limit)
            .fetch_all(self.db().pool())
            .await?
            .into_iter()
            .map(Queue::try_from)
            .collect()
    }

    async fn assert_valid_dead_letter(
        &self,
        name: &QueueName,
        dead_letter: &QueueName,
    ) -> Result<(), Error> {
        if name == dead_letter {
            return Err(Error::InvalidOption {
                option: "dead_letter",
                rule: "cannot be the queue itself",
            });
        }
        self.queue_cache(dead_letter).await.map(drop)
    }

    async fn assert_not_a_dead_letter(&self, name: &QueueName) -> Result<(), Error> {
        sqlx::query(safe(plan::dead_letter_referrer(
            self.schema(),
        )))
        .bind(name.as_str())
        .fetch_optional(self.db().pool())
        .await?
        .map_or(Ok(()), |row| {
            Err(Error::QueueInUse {
                queue: name.to_string(),
                referrer: row.get("name"),
                referrer_kind: row.get("kind"),
            })
        })
    }

    async fn delete_jobs_of(&self, name: &str, selection: JobSelection) -> Result<u64, Error> {
        let name = QueueName::try_from(name)?;
        let queue = self.queue_cache(&name).await?;
        self.delete_in_batches(&queue, selection).await
    }

    async fn delete_in_batches(
        &self,
        queue: &Queue,
        selection: JobSelection,
    ) -> Result<u64, Error> {
        let mut after: Option<Uuid> = None;
        let mut deleted: i64 = 0;
        let mut retained: i64 = 0;
        loop {
            let sql = plan::delete_jobs_batch(
                self.schema(),
                queue.table(),
                queue.name(),
                selection,
                after,
            );
            let (cursor, batch_deleted, batch_retained): (Option<Uuid>, i32, i32) =
                sqlx::query_as(safe(sql))
                    .fetch_one(self.db().pool())
                    .await?;
            deleted += i64::from(batch_deleted);
            retained += i64::from(batch_retained);
            match cursor {
                Some(next) => after = Some(next),
                None => break,
            }
        }
        if deleted > 0 {
            sqlx::query(safe(plan::reduce_retained_count(
                self.schema(),
            )))
            .bind(queue.name().as_str())
            .bind(retained)
            .bind(deleted)
            .execute(self.db().pool())
            .await?;
        }
        Ok(u64::try_from(deleted).unwrap_or_default())
    }

    async fn delete_queue_with_retries(&self, name: &QueueName) -> Result<(), Error> {
        let sql = plan::delete_queue(self.schema(), name);
        let mut attempt = 1;
        loop {
            match self.db().execute_script(sql.clone()).await {
                Err(error) if is_lock_not_available(&error) && attempt < DELETE_QUEUE_ATTEMPTS => {
                    tokio::time::sleep(retry_delay(attempt)).await;
                    attempt += 1;
                }
                outcome => return outcome,
            }
        }
    }
}

fn is_lock_not_available(error: &Error) -> bool {
    match error {
        Error::Database(sqlx::Error::Database(database_error)) => {
            database_error.code().as_deref() == Some(LOCK_NOT_AVAILABLE)
        }
        _ => false,
    }
}

fn retry_delay(attempt: u32) -> Duration {
    let base = (25_u64 << (attempt - 1).min(10)).min(DELETE_QUEUE_MAX_DELAY_MS);
    let jitter_percent = 50 + (Uuid::new_v4().as_u128() % 51) as u64;
    Duration::from_millis(base * jitter_percent / 100)
}

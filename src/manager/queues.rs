use std::time::Duration;

use crate::{
    Error, PgBoss,
    adapters::random,
    db::rows::QueueRow,
    db::{Statement, from_row},
    domain::{
        JobId, Page, Patch, Queue, QueueName, QueueOptions, UpdateQueueOptions, retry::doubled,
    },
    plans::{
        job_table::BASE_JOB_TABLE,
        queue::{self as plan, JobSelection, ZeroedQueues},
    },
};

const DELETE_QUEUE_ATTEMPTS: u32 = 12;
const DELETE_QUEUE_BASE_DELAY: Duration = Duration::from_millis(25);
const DELETE_QUEUE_MAX_DELAY: Duration = Duration::from_millis(400);
const LOCK_NOT_AVAILABLE: &str = "55P03";

/// What keeps a queue from being deleted: a queue or a job using it as dead letter queue.
struct Referrer {
    name: String,
    kind: String,
}

from_row!(Referrer { name, kind });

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
    pub async fn find_queue(&self, name: &str) -> Result<Option<Queue>, Error> {
        let name = QueueName::try_from(name)?;
        self.queue_named(&name).await
    }

    /// Returns every queue, ordered by name.
    pub async fn queues(&self) -> Result<Vec<Queue>, Error> {
        self.query_queues(QueueFilter::default()).await
    }

    /// Returns the queues with these names that exist, ordered by name.
    pub async fn queues_named<I>(&self, names: I) -> Result<Vec<Queue>, Error>
    where
        I: IntoIterator,
        I::Item: AsRef<str>,
    {
        let names = names
            .into_iter()
            .map(|name| QueueName::try_from(name.as_ref()).map(|name| name.to_string()))
            .collect::<Result<Vec<_>, _>>()?;
        self.query_queues(QueueFilter {
            names: Some(names),
            ..QueueFilter::default()
        })
        .await
    }

    /// Returns a page of queues ordered by name; the cursor is a queue name. With no limit, the
    /// page holds every queue after the cursor.
    pub async fn queues_page(&self, page: Page<String>) -> Result<Vec<Queue>, Error> {
        let after = page
            .cursor()
            .map(|name| QueueName::try_from(name.as_str()))
            .transpose()?;
        self.query_queues(QueueFilter {
            names: None,
            after: after.map(|name| name.to_string()),
            limit: page.size().map(i64::from),
        })
        .await
    }

    /// Changes the settings of a queue.
    pub async fn update_queue(&self, name: &str, options: UpdateQueueOptions) -> Result<(), Error> {
        let name = QueueName::try_from(name)?;
        if let Patch::Set(dead_letter) = options.dead_letter() {
            self.assert_valid_dead_letter(&name, dead_letter).await?;
        }
        Statement::new(plan::update_queue(self.schema()))
            .bind(name.as_str())
            .bind(plan::update_payload(&options))
            .execute(&mut self.db().pool())
            .await?;
        self.reload_queue_cache(&name).await
    }

    /// Keeps workers from fetching jobs from a queue until it is resumed.
    pub async fn pause_queue(&self, name: &str) -> Result<(), Error> {
        let name = QueueName::try_from(name)?;
        Statement::new(plan::pause_queue(self.schema()))
            .bind(name.as_str())
            .fetch_optional::<()>(&mut self.db().pool())
            .await?
            .ok_or_else(|| Error::QueueNotFound(name.to_string()))
    }

    /// Lets workers fetch jobs from a paused queue again.
    pub async fn resume_queue(&self, name: &str) -> Result<(), Error> {
        let name = QueueName::try_from(name)?;
        let notify: bool = Statement::new(plan::resume_queue(self.schema()))
            .bind(name.as_str())
            .fetch_optional_scalar(&mut self.db().pool())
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
        let Some(queue) = self.queue_named(&name).await? else {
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
        let queue = self.queue_for(name).await?;
        if !queue.partition() {
            return self
                .delete_in_batches(&queue, JobSelection::All)
                .await
                .map(Some);
        }
        self.truncate_jobs(queue.table(), Some(queue.name())).await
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
        Statement::new(plan::truncate_table(schema, table))
            .execute(&mut self.db().pool())
            .await?;
        let zero = match queue {
            Some(name) => Statement::new(plan::zero_queue_stats(
                schema,
                ZeroedQueues::One,
            ))
            .bind(name.as_str()),
            None => Statement::new(plan::zero_queue_stats(
                schema,
                ZeroedQueues::All,
            )),
        };
        zero.execute(&mut self.db().pool()).await?;
        Ok(None)
    }

    pub(crate) async fn queue_cache(&self, name: &QueueName) -> Result<Queue, Error> {
        if let Some(queue) = self.cached_queue(name) {
            return Ok(queue);
        }
        let queue = self
            .queue_named(name)
            .await?
            .ok_or_else(|| Error::QueueNotFound(name.to_string()))?;
        self.cache_queue(queue.clone());
        Ok(queue)
    }

    pub(crate) async fn reload_queue_cache(&self, name: &QueueName) -> Result<(), Error> {
        match self.queue_named(name).await? {
            Some(queue) => self.cache_queue(queue),
            None => self.evict_queue_cache(name),
        }
        Ok(())
    }

    pub(crate) async fn refresh_queue_cache(&self) -> Result<(), Error> {
        let queues = self.queues().await?;
        self.telemetry().observe_queues(&queues);
        self.replace_queue_cache(queues);
        Ok(())
    }

    async fn queue_named(&self, name: &QueueName) -> Result<Option<Queue>, Error> {
        let mut queues = self
            .query_queues(QueueFilter {
                names: Some(vec![name.to_string()]),
                ..QueueFilter::default()
            })
            .await?;
        Ok(queues.pop())
    }

    async fn query_queues(&self, filter: QueueFilter) -> Result<Vec<Queue>, Error> {
        Statement::new(plan::get_queues(self.schema()))
            .bind(filter.names)
            .bind(filter.after)
            .bind(filter.limit)
            .fetch_all::<QueueRow>(&mut self.db().pool())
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
        Statement::new(plan::dead_letter_referrer(
            self.schema(),
        ))
        .bind(name.as_str())
        .fetch_optional::<Referrer>(&mut self.db().pool())
        .await?
        .map_or(Ok(()), |referrer| {
            Err(Error::QueueInUse {
                queue: name.to_string(),
                referrer: referrer.name,
                referrer_kind: referrer.kind,
            })
        })
    }

    async fn delete_jobs_of(&self, name: &str, selection: JobSelection) -> Result<u64, Error> {
        let queue = self.queue_for(name).await?;
        self.delete_in_batches(&queue, selection).await
    }

    async fn delete_in_batches(
        &self,
        queue: &Queue,
        selection: JobSelection,
    ) -> Result<u64, Error> {
        let mut after: Option<JobId> = None;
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
            let (cursor, batch_deleted, batch_retained): (Option<JobId>, i32, i32) =
                Statement::new(sql).fetch_one(&mut self.db().pool()).await?;
            deleted += i64::from(batch_deleted);
            retained += i64::from(batch_retained);
            match cursor {
                Some(next) => after = Some(next),
                None => break,
            }
        }
        if deleted > 0 {
            Statement::new(plan::reduce_retained_count(
                self.schema(),
            ))
            .bind(queue.name().as_str())
            .bind(retained)
            .bind(deleted)
            .execute(&mut self.db().pool())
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
                    crate::rt::sleep(retry_delay(attempt)).await;
                    attempt += 1;
                }
                outcome => return outcome,
            }
        }
    }
}

fn is_lock_not_available(error: &Error) -> bool {
    error.sql_state() == Some(LOCK_NOT_AVAILABLE)
}

/// The wait before delete attempt `attempt + 1`: the doubled delay, cut to a random 50–100% so
/// racing deletes spread out.
fn retry_delay(attempt: u32) -> Duration {
    let delay = doubled(
        DELETE_QUEUE_BASE_DELAY,
        attempt.saturating_sub(1),
        DELETE_QUEUE_MAX_DELAY,
    );
    delay * (50 + random::below(51)) / 100
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_delete_retry_waits_half_to_all_of_its_doubled_delay() {
        let within = |attempt: u32, low: u64, high: u64| {
            (0..200).all(|_| {
                let millis = u64::try_from(retry_delay(attempt).as_millis()).unwrap_or(u64::MAX);
                (low..=high).contains(&millis)
            })
        };
        assert!(within(0, 12, 25));
        assert!(within(1, 12, 25));
        assert!(within(3, 50, 100));
        assert!(within(u32::MAX, 200, 400));
    }
}

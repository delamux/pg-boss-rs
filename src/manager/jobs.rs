use std::{collections::HashMap, time::Duration};

use serde_json::Value;

use crate::{
    Error, Payload, PgBoss,
    db::rows::JobDetailsRow,
    db::{Db, Statement},
    domain::{
        CommandResponse, CompleteOptions, JobDetails, JobId, JobRefs, Queue, QueueName,
        SendOptions, StartAfter, debounce_delay_seconds, output_value,
    },
    plans::jobs as plan,
    telemetry::{Attempted, Operation, conventions::attach_carrier},
};

const QUEUE_FOREIGN_KEY: &str = "q_fkey";
const DEAD_LETTER_FOREIGN_KEY: &str = "dlq_fkey";
const UNDEFINED_TABLE: &str = "42P01";

impl PgBoss {
    /// Sends a job. Returns its id, or `None` when the queue policy or a throttle deduplicated it.
    pub async fn send(
        &self,
        name: &str,
        data: impl Into<Option<Payload>>,
        options: SendOptions,
    ) -> Result<Option<JobId>, Error> {
        self.send_on(
            &mut self.pool(),
            name,
            data.into(),
            options,
        )
        .await
    }

    pub(crate) async fn send_on(
        &self,
        db: &mut impl Db,
        name: &str,
        data: Option<Value>,
        options: SendOptions,
    ) -> Result<Option<JobId>, Error> {
        let name = QueueName::try_from(name)?;
        let data = data.filter(|value| !value.is_null());
        let queue = self.queue_cache(&name).await?;
        queue
            .policy()
            .check_singleton_key(options.singleton_key.as_deref())?;
        let sent = self
            .telemetry()
            .send(
                Operation::Send,
                Some(name.as_str()),
                Attempted::Jobs(1),
                |id: &Option<JobId>| id.iter().copied().collect(),
                |carrier| {
                    self.send_once(
                        db,
                        &queue,
                        data.as_ref(),
                        &options,
                        carrier,
                    )
                },
            )
            .await?;
        if let Some(id) = sent {
            self.spy_created(&name, id, data.as_ref());
        }
        Ok(sent)
    }

    /// Inserts one job, and when a debounce refused it for this slot, queues it for the next.
    async fn send_once(
        &self,
        db: &mut impl Db,
        queue: &Queue,
        data: Option<&Value>,
        options: &SendOptions,
        carrier: Option<Value>,
    ) -> Result<Option<JobId>, Error> {
        let first = self
            .insert_one(
                db,
                queue,
                data,
                options,
                None,
                carrier.as_ref(),
            )
            .await?;
        match (first, options.throttle) {
            (Some(id), _) => Ok(Some(id)),
            (None, Some(throttle)) if throttle.next_slot => {
                let now: i64 = Statement::new(plan::database_epoch_millis(
                    self.schema(),
                ))
                .fetch_scalar(db)
                .await?;
                let delay = Duration::from_secs(debounce_delay_seconds(
                    throttle.seconds,
                    now,
                ));
                let delayed = SendOptions {
                    start_after: Some(StartAfter::Delay(delay)),
                    ..options.clone()
                };
                self.insert_one(
                    db,
                    queue,
                    data,
                    &delayed,
                    Some(throttle.seconds),
                    carrier.as_ref(),
                )
                .await
            }
            (None, _) => Ok(None),
        }
    }

    /// Sends a job that starts later.
    pub async fn send_after(
        &self,
        name: &str,
        data: impl Into<Option<Payload>>,
        options: SendOptions,
        start_after: StartAfter,
    ) -> Result<Option<JobId>, Error> {
        let options = SendOptions {
            start_after: Some(start_after),
            ..options
        };
        self.send(name, data, options).await
    }

    /// Sends a job unless one was already accepted in the current slot of `slot` length.
    pub async fn send_throttled(
        &self,
        name: &str,
        data: impl Into<Option<Payload>>,
        options: SendOptions,
        slot: Duration,
        key: Option<&str>,
    ) -> Result<Option<JobId>, Error> {
        let options = options.throttled(slot, key.map(str::to_string), false)?;
        self.send(name, data, options).await
    }

    /// Like [`PgBoss::send_throttled`], but a job refused for the current slot is queued for the next one.
    pub async fn send_debounced(
        &self,
        name: &str,
        data: impl Into<Option<Payload>>,
        options: SendOptions,
        slot: Duration,
        key: Option<&str>,
    ) -> Result<Option<JobId>, Error> {
        let options = options.throttled(slot, key.map(str::to_string), true)?;
        self.send(name, data, options).await
    }

    /// Sends several jobs in one statement. Returns the ids of the jobs that were created.
    pub async fn insert(
        &self,
        name: &str,
        jobs: impl IntoIterator<Item = (Option<Payload>, SendOptions)>,
    ) -> Result<Vec<JobId>, Error> {
        self.insert_on(
            &mut self.pool(),
            name,
            jobs.into_iter().collect(),
        )
        .await
    }

    pub(crate) async fn insert_on(
        &self,
        db: &mut impl Db,
        name: &str,
        jobs: Vec<(Option<Value>, SendOptions)>,
    ) -> Result<Vec<JobId>, Error> {
        let queue = self.queue_for(name).await?;
        let name = queue.name().clone();
        jobs.iter().try_for_each(|(_, options)| {
            queue
                .policy()
                .check_singleton_key(options.singleton_key.as_deref())
        })?;
        // A spy records each job from what was sent, matched by id: skipped conflicts shift the
        // returned ids out of line with the jobs, and reading the jobs back could find a woken
        // worker already holding one. So every job gets its id here, as the database would.
        let watched = self.spy(&name).is_some();
        let jobs: Vec<(Option<Value>, SendOptions)> = if watched {
            jobs.into_iter()
                .map(|(data, mut options)| {
                    options.id.get_or_insert_with(JobId::random);
                    (data, options)
                })
                .collect()
        } else {
            jobs
        };
        let sent: Option<HashMap<JobId, Option<Value>>> = watched.then(|| {
            jobs.iter()
                .filter_map(|(data, options)| {
                    options.id.map(|id| {
                        (
                            id,
                            data.clone().filter(|value| !value.is_null()),
                        )
                    })
                })
                .collect()
        });
        let payload: Vec<Value> = jobs
            .iter()
            .map(|(data, options)| plan::job_payload(data.as_ref(), options, None))
            .collect();
        let dead_letter = jobs
            .iter()
            .find_map(|(_, options)| options.settings.dead_letter.clone());
        let ids = self
            .telemetry()
            .send(
                Operation::Insert,
                Some(name.as_str()),
                Attempted::Jobs(jobs.len()),
                |ids: &Vec<JobId>| ids.clone(),
                |carrier| async move {
                    let mut payload = Value::Array(payload);
                    attach_carrier(&mut payload, carrier.as_ref());
                    self.run_insert(db, &queue, payload, dead_letter).await
                },
            )
            .await?;
        if let Some(sent) = sent {
            ids.iter()
                .filter_map(|id| sent.get(id).map(|data| (*id, data)))
                .for_each(|(id, data)| self.spy_created(&name, id, data.as_ref()));
        }
        Ok(ids)
    }

    /// Marks active jobs as completed, storing `output` on them.
    ///
    /// Given [`Job`](crate::Job)s or [`JobAttempt`](crate::JobAttempt)s rather than ids, it only completes
    /// jobs still active under the attempt that was fetched.
    pub async fn complete(
        &self,
        name: &str,
        jobs: impl Into<JobRefs>,
        output: impl Into<Option<Payload>>,
    ) -> Result<CommandResponse, Error> {
        self.complete_with(
            name,
            jobs,
            output,
            CompleteOptions::default(),
        )
        .await
    }

    /// Like [`PgBoss::complete`], with options: `include_queued` completes jobs that have not
    /// started yet too.
    pub async fn complete_with(
        &self,
        name: &str,
        jobs: impl Into<JobRefs>,
        output: impl Into<Option<Payload>>,
        options: CompleteOptions,
    ) -> Result<CommandResponse, Error> {
        self.complete_on(
            &mut self.pool(),
            name,
            jobs.into(),
            output.into(),
            options,
        )
        .await
    }

    pub(crate) async fn complete_on(
        &self,
        db: &mut impl Db,
        name: &str,
        jobs: JobRefs,
        output: Option<Value>,
        options: CompleteOptions,
    ) -> Result<CommandResponse, Error> {
        let queue = self.queue_for(name).await?;
        let output = output_value(output);
        let ids = jobs.ids();
        self.telemetry()
            .settle(
                Operation::Complete,
                queue.name().as_str(),
                &ids,
                || {
                    let sql = plan::complete_jobs(
                        self.schema(),
                        queue.table(),
                        options.include_queued,
                        jobs.fence().is_some(),
                    );
                    self.settle_command(db, sql, &queue, &jobs, Some(output))
                },
            )
            .await
    }

    /// Fails jobs: each is retried while it has retries left, and is otherwise failed and copied
    /// to its dead letter queue. Given [`Job`](crate::Job)s or attempts, it is fenced like
    /// [`PgBoss::complete`].
    pub async fn fail(
        &self,
        name: &str,
        jobs: impl Into<JobRefs>,
        output: impl Into<Option<Payload>>,
    ) -> Result<CommandResponse, Error> {
        self.fail_on(
            &mut self.pool(),
            name,
            jobs.into(),
            output.into(),
        )
        .await
    }

    pub(crate) async fn fail_on(
        &self,
        db: &mut impl Db,
        name: &str,
        jobs: JobRefs,
        output: Option<Value>,
    ) -> Result<CommandResponse, Error> {
        let queue = self.queue_for(name).await?;
        let output = output_value(output);
        let ids = jobs.ids();
        self.telemetry()
            .settle(
                Operation::Fail,
                queue.name().as_str(),
                &ids,
                || {
                    let sql = plan::fail_jobs(
                        self.schema(),
                        queue.table(),
                        jobs.fence().is_some(),
                    );
                    self.settle_command(db, sql, &queue, &jobs, Some(output))
                },
            )
            .await
    }

    /// Cancels jobs that have not finished. Given [`Job`](crate::Job)s or attempts, it is fenced like
    /// [`PgBoss::complete`].
    pub async fn cancel(
        &self,
        name: &str,
        jobs: impl Into<JobRefs>,
    ) -> Result<CommandResponse, Error> {
        self.cancel_on(&mut self.pool(), name, jobs.into()).await
    }

    pub(crate) async fn cancel_on(
        &self,
        db: &mut impl Db,
        name: &str,
        jobs: JobRefs,
    ) -> Result<CommandResponse, Error> {
        let ids = jobs.ids();
        self.telemetry()
            .settle(
                Operation::Cancel,
                name,
                &ids,
                || async {
                    let queue = self.queue_for(name).await?;
                    let sql = plan::cancel_jobs(
                        self.schema(),
                        queue.table(),
                        jobs.fence().is_some(),
                    );
                    self.settle_command(db, sql, &queue, &jobs, None).await
                },
            )
            .await
    }

    /// Runs a settle statement, binding `$1` queue, `$2` ids, the output when there is one, and
    /// the attempt fence last.
    pub(crate) async fn postpone(
        &self,
        name: &str,
        jobs: JobRefs,
        output: Value,
        delay: Option<Duration>,
    ) -> Result<CommandResponse, Error> {
        let queue = self.queue_for(name).await?;
        let ids = jobs.ids();
        self.telemetry()
            .settle(
                Operation::Fail,
                queue.name().as_str(),
                &ids,
                || async {
                    let sql = plan::postpone_jobs(self.schema(), queue.table());
                    let (affected, settled) = Statement::new(sql)
                        .bind(queue.name().as_str())
                        .bind(&ids)
                        .bind(output)
                        .bind(jobs.fence().unwrap_or_default())
                        .bind(delay.map(|delay| delay.as_secs_f64()))
                        .fetch_one::<(i64, Vec<JobId>)>(&mut self.pool())
                        .await?;
                    self.wake_workers(queue.name());
                    Ok(CommandResponse::settled(
                        &ids, affected, settled,
                    ))
                },
            )
            .await
    }

    pub(crate) async fn settle_command(
        &self,
        db: &mut impl Db,
        sql: String,
        queue: &Queue,
        jobs: &JobRefs,
        output: Option<Option<Value>>,
    ) -> Result<CommandResponse, Error> {
        let ids = jobs.ids();
        let mut query = Statement::new(sql).bind(queue.name().as_str()).bind(&ids);
        if let Some(output) = output {
            query = query.bind(output);
        }
        if let Some(fence) = jobs.fence() {
            query = query.bind(fence);
        }
        let (affected, settled) = query.fetch_one::<(i64, Vec<JobId>)>(db).await?;
        Ok(CommandResponse::settled(
            &ids, affected, settled,
        ))
    }

    /// Moves failed jobs back to retry, granting each one more retry.
    pub async fn retry(&self, name: &str, ids: &[JobId]) -> Result<CommandResponse, Error> {
        self.count_command(
            &mut self.pool(),
            name,
            ids,
            plan::retry_jobs,
        )
        .await
    }

    pub(crate) async fn retry_on(
        &self,
        db: &mut impl Db,
        name: &str,
        ids: &[JobId],
    ) -> Result<CommandResponse, Error> {
        self.count_command(db, name, ids, plan::retry_jobs).await
    }

    /// Puts cancelled jobs back in the queue.
    pub async fn resume(&self, name: &str, ids: &[JobId]) -> Result<CommandResponse, Error> {
        self.resume_on(&mut self.pool(), name, ids).await
    }

    /// Resumes through `db`. Inside a caller's transaction the queue's retained count is left
    /// to the supervisor's recount, as upstream does.
    pub(crate) async fn resume_on(
        &self,
        db: &mut impl Db,
        name: &str,
        ids: &[JobId],
    ) -> Result<CommandResponse, Error> {
        let queue = self.queue_for(name).await?;
        let (affected, retained) = self
            .counted_with_retained(
                db,
                &queue,
                ids,
                plan::resume_jobs(self.schema(), queue.table()),
            )
            .await?;
        if db.autocommits() {
            self.reduce_retained(&queue, retained, 0).await?;
        }
        Ok(CommandResponse::new(ids, affected))
    }

    /// Deletes jobs, whatever their state. Given [`Job`](crate::Job)s or attempts, it only deletes jobs
    /// still active under the attempt that was fetched.
    pub async fn delete_job(
        &self,
        name: &str,
        jobs: impl Into<JobRefs>,
    ) -> Result<CommandResponse, Error> {
        self.delete_job_on(&mut self.pool(), name, jobs.into())
            .await
    }

    /// Deletes through `db`. Inside a caller's transaction the queue's retained count is left
    /// to the supervisor's recount, as upstream does.
    pub(crate) async fn delete_job_on(
        &self,
        db: &mut impl Db,
        name: &str,
        jobs: JobRefs,
    ) -> Result<CommandResponse, Error> {
        let ids = jobs.ids();
        self.telemetry()
            .settle(
                Operation::Delete,
                name,
                &ids,
                || async {
                    let queue = self.queue_for(name).await?;
                    let sql = plan::delete_jobs(
                        self.schema(),
                        queue.table(),
                        jobs.fence().is_some(),
                    );
                    let mut query = Statement::new(sql).bind(queue.name().as_str()).bind(&ids);
                    if let Some(fence) = jobs.fence() {
                        query = query.bind(fence);
                    }
                    let (affected, settled, retained) =
                        query.fetch_one::<(i64, Vec<JobId>, i64)>(db).await?;
                    if db.autocommits() {
                        self.reduce_retained(&queue, retained, retained).await?;
                    }
                    Ok(CommandResponse::settled(
                        &ids, affected, settled,
                    ))
                },
            )
            .await
    }

    /// Returns a job with every stored field, if it exists.
    pub async fn get_job_by_id(&self, name: &str, id: JobId) -> Result<Option<JobDetails>, Error> {
        self.get_job_by_id_on(&mut self.pool(), name, id).await
    }

    pub(crate) async fn get_job_by_id_on(
        &self,
        db: &mut impl Db,
        name: &str,
        id: JobId,
    ) -> Result<Option<JobDetails>, Error> {
        let queue = self.queue_for(name).await?;
        Statement::new(plan::get_job(
            self.schema(),
            queue.table(),
        ))
        .bind(queue.name().as_str())
        .bind(id)
        .fetch_optional::<JobDetailsRow>(db)
        .await?
        .map(JobDetails::try_from)
        .transpose()
    }

    pub(crate) async fn queue_for(&self, name: &str) -> Result<Queue, Error> {
        let name = QueueName::try_from(name)?;
        self.queue_cache(&name).await
    }

    async fn insert_one(
        &self,
        db: &mut impl Db,
        queue: &Queue,
        data: Option<&Value>,
        options: &SendOptions,
        offset: Option<u64>,
        carrier: Option<&Value>,
    ) -> Result<Option<JobId>, Error> {
        let mut payload = Value::Array(vec![plan::job_payload(
            data, options, offset,
        )]);
        attach_carrier(&mut payload, carrier);
        let dead_letter = options.settings.dead_letter.clone();
        self.run_insert(db, queue, payload, dead_letter)
            .await
            .map(|ids| ids.into_iter().next())
    }

    async fn run_insert(
        &self,
        db: &mut impl Db,
        queue: &Queue,
        payload: Value,
        dead_letter: Option<QueueName>,
    ) -> Result<Vec<JobId>, Error> {
        let sql = plan::insert_jobs(
            self.schema(),
            queue.table(),
            queue.name(),
            queue.notify(),
        );
        let ids: Vec<JobId> = Statement::new(sql)
            .bind(payload.to_string())
            .fetch_scalars(db)
            .await
            .map_err(|error| self.insert_error(queue, dead_letter, error))?;
        if !ids.is_empty() {
            self.wake_workers_after(db, queue.name());
        }
        Ok(ids)
    }

    fn insert_error(&self, queue: &Queue, dead_letter: Option<QueueName>, error: Error) -> Error {
        match error.constraint() {
            Some(QUEUE_FOREIGN_KEY) => self.queue_gone(queue),
            Some(DEAD_LETTER_FOREIGN_KEY) => dead_letter
                .or_else(|| queue.dead_letter().cloned())
                .map(|name| Error::QueueNotFound(name.to_string()))
                .unwrap_or(error),
            _ => self.on_missing_table(queue, error),
        }
    }

    pub(crate) fn on_missing_table(&self, queue: &Queue, error: Error) -> Error {
        match error.sql_state() {
            Some(UNDEFINED_TABLE) => self.queue_gone(queue),
            _ => error,
        }
    }

    fn queue_gone(&self, queue: &Queue) -> Error {
        self.evict_queue_cache(queue.name());
        Error::QueueNotFound(queue.name().to_string())
    }

    async fn count_command(
        &self,
        db: &mut impl Db,
        name: &str,
        ids: &[JobId],
        plan: fn(&crate::SchemaName, &str) -> String,
    ) -> Result<CommandResponse, Error> {
        let queue = self.queue_for(name).await?;
        let affected: i64 = Statement::new(plan(self.schema(), queue.table()))
            .bind(queue.name().as_str())
            .bind(ids)
            .fetch_scalar(db)
            .await?;
        Ok(CommandResponse::new(ids, affected))
    }

    async fn counted_with_retained(
        &self,
        db: &mut impl Db,
        queue: &Queue,
        ids: &[JobId],
        sql: String,
    ) -> Result<(i64, i64), Error> {
        Statement::new(sql)
            .bind(queue.name().as_str())
            .bind(ids)
            .fetch_one(db)
            .await
    }

    async fn reduce_retained(
        &self,
        queue: &Queue,
        retained: i64,
        deleted: i64,
    ) -> Result<(), Error> {
        if retained == 0 {
            return Ok(());
        }
        Statement::new(crate::plans::queue::reduce_retained_count(self.schema()))
            .bind(queue.name().as_str())
            .bind(retained)
            .bind(deleted)
            .execute(&mut self.pool())
            .await
            .map(drop)
    }
}

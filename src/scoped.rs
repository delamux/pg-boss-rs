//! Running pg-boss statements on a connection the caller holds, usually inside its own
//! transaction, so a job is sent, settled or scheduled atomically with the caller's writes.

use std::collections::BTreeMap;

use crate::{
    CommandResponse, CompleteOptions, DependencyRef, Error, FetchOptions, FlowJob, Job, JobDetails,
    JobRefs, JobTarget, JobUpdate, Payload, PgBoss, ScheduleOptions, SendOptions, UpsertResult,
    adapters::sql::PgConnection,
    domain::{JobId, SessionId},
    plans::flow as flow_plan,
};

/// A [`PgBoss`] bound to a connection the caller holds, from [`PgBoss::on`].
///
/// Every statement runs inline on that connection: inside a transaction it commits or rolls
/// back with the caller's own writes. Nothing here opens a transaction of its own, so the
/// pool versions' extras that rely on one are left out:
///
/// - `upsert` runs once, without the retry the pool version makes on a serialization failure;
/// - `fetch` claims in one statement, and with group limits gives back on the same connection
///   without trying again after a race;
/// - `delete_job` and `resume` leave a queue's retained count to the supervisor's recount;
/// - local workers are not woken, since nothing is committed yet; the `NOTIFY` a queue sends
///   is transactional and reaches listeners at commit.
///
/// ```no_run
/// # async fn example(boss: pg_boss::PgBoss) -> Result<(), pg_boss::Error> {
/// let mut tx = boss.pool().begin().await?;
/// // ... the caller's own writes on `&mut *tx` ...
/// boss.on(&mut tx).send("emails", None).await?;
/// tx.commit().await?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct Scoped<'b, 'c> {
    boss: &'b PgBoss,
    connection: &'c mut PgConnection,
}

impl PgBoss {
    /// Binds this instance to a connection the caller holds, such as `&mut tx` for an open
    /// [`sqlx::Transaction`], so its statements join the caller's transaction.
    pub fn on<'c>(&self, connection: &'c mut PgConnection) -> Scoped<'_, 'c> {
        Scoped {
            boss: self,
            connection,
        }
    }
}

impl Scoped<'_, '_> {
    /// Prepares a settle that may be a transactional handler settling its own batch through the
    /// transaction it was handed: the session that settle runs on, when an open batch holds any
    /// of `jobs`, and `jobs` fenced to the attempts that batch holds when the session is its own.
    /// The worker then recognises those jobs as settled by the handler and leaves them as the
    /// handler left them.
    async fn handler_settle(
        &mut self,
        jobs: JobRefs,
    ) -> Result<(Option<SessionId>, JobRefs), Error> {
        let session = self.boss.batch_session(self.connection, &jobs).await?;
        Ok((
            session,
            self.boss.fence_for_batch(session, jobs),
        ))
    }

    /// [`PgBoss::send`] on the caller's connection.
    pub async fn send(
        &mut self,
        name: &str,
        data: impl Into<Option<Payload>>,
    ) -> Result<Option<JobId>, Error> {
        self.send_with(name, data, SendOptions::default()).await
    }

    /// [`PgBoss::send_with`] on the caller's connection.
    pub async fn send_with(
        &mut self,
        name: &str,
        data: impl Into<Option<Payload>>,
        options: SendOptions,
    ) -> Result<Option<JobId>, Error> {
        self.boss
            .send_on(
                &mut self.connection,
                name,
                data.into(),
                options,
            )
            .await
    }

    /// [`PgBoss::insert`] on the caller's connection.
    pub async fn insert(
        &mut self,
        name: &str,
        jobs: impl IntoIterator<Item = (Option<Payload>, SendOptions)>,
    ) -> Result<Vec<JobId>, Error> {
        self.boss
            .insert_on(
                &mut self.connection,
                name,
                jobs.into_iter().collect(),
            )
            .await
    }

    /// [`PgBoss::publish`] on the caller's connection.
    pub async fn publish(
        &mut self,
        event: &str,
        data: impl Into<Option<Payload>>,
    ) -> Result<(), Error> {
        self.publish_with(event, data, SendOptions::default()).await
    }

    /// [`PgBoss::publish_with`] on the caller's connection.
    pub async fn publish_with(
        &mut self,
        event: &str,
        data: impl Into<Option<Payload>>,
        options: SendOptions,
    ) -> Result<(), Error> {
        self.boss
            .publish_on(
                &mut self.connection,
                event,
                data.into(),
                options,
            )
            .await
    }

    /// [`PgBoss::fetch`] on the caller's connection: the claims commit with the caller.
    pub async fn fetch(&mut self, name: &str, options: FetchOptions) -> Result<Vec<Job>, Error> {
        self.boss
            .fetch_inline(&mut *self.connection, name, options)
            .await
    }

    /// [`PgBoss::complete`] on the caller's connection.
    pub async fn complete(
        &mut self,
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

    /// [`PgBoss::complete_with`] on the caller's connection.
    pub async fn complete_with(
        &mut self,
        name: &str,
        jobs: impl Into<JobRefs>,
        output: impl Into<Option<Payload>>,
        options: CompleteOptions,
    ) -> Result<CommandResponse, Error> {
        let (session, jobs) = self.handler_settle(jobs.into()).await?;
        let response = self
            .boss
            .complete_on(
                &mut self.connection,
                name,
                jobs,
                output.into(),
                options,
            )
            .await?;
        self.boss.record_batch_settle(session, &response);
        Ok(response)
    }

    /// [`PgBoss::fail`] on the caller's connection.
    pub async fn fail(
        &mut self,
        name: &str,
        jobs: impl Into<JobRefs>,
        output: impl Into<Option<Payload>>,
    ) -> Result<CommandResponse, Error> {
        let (session, jobs) = self.handler_settle(jobs.into()).await?;
        let response = self
            .boss
            .fail_on(
                &mut self.connection,
                name,
                jobs,
                output.into(),
            )
            .await?;
        self.boss.record_batch_settle(session, &response);
        Ok(response)
    }

    /// [`PgBoss::cancel`] on the caller's connection.
    pub async fn cancel(
        &mut self,
        name: &str,
        jobs: impl Into<JobRefs>,
    ) -> Result<CommandResponse, Error> {
        let (session, jobs) = self.handler_settle(jobs.into()).await?;
        let response = self
            .boss
            .cancel_on(&mut self.connection, name, jobs)
            .await?;
        self.boss.record_batch_settle(session, &response);
        Ok(response)
    }

    /// [`PgBoss::delete_job`] on the caller's connection.
    pub async fn delete_job(
        &mut self,
        name: &str,
        jobs: impl Into<JobRefs>,
    ) -> Result<CommandResponse, Error> {
        let (session, jobs) = self.handler_settle(jobs.into()).await?;
        let response = self
            .boss
            .delete_job_on(&mut self.connection, name, jobs)
            .await?;
        self.boss.record_batch_settle(session, &response);
        Ok(response)
    }

    /// [`PgBoss::resume`] on the caller's connection.
    pub async fn resume(&mut self, name: &str, ids: &[JobId]) -> Result<CommandResponse, Error> {
        self.boss.resume_on(&mut self.connection, name, ids).await
    }

    /// [`PgBoss::retry`] on the caller's connection.
    pub async fn retry(&mut self, name: &str, ids: &[JobId]) -> Result<CommandResponse, Error> {
        self.boss.retry_on(&mut self.connection, name, ids).await
    }

    /// [`PgBoss::restore`] on the caller's connection.
    pub async fn restore(&mut self, name: &str, ids: &[JobId]) -> Result<(), Error> {
        self.boss.restore_on(&mut self.connection, name, ids).await
    }

    /// [`PgBoss::touch`] on the caller's connection.
    pub async fn touch(
        &mut self,
        name: &str,
        jobs: impl Into<JobRefs>,
    ) -> Result<CommandResponse, Error> {
        self.boss
            .touch_on(&mut self.connection, name, jobs.into())
            .await
    }

    /// [`PgBoss::update`] on the caller's connection.
    pub async fn update(
        &mut self,
        name: &str,
        target: JobTarget,
        changes: JobUpdate,
    ) -> Result<Vec<JobId>, Error> {
        self.boss
            .update_on(
                &mut self.connection,
                name,
                &target,
                &changes,
            )
            .await
    }

    /// [`PgBoss::upsert`] on the caller's connection, once, with no retry.
    pub async fn upsert(
        &mut self,
        name: &str,
        target: JobTarget,
        changes: JobUpdate,
    ) -> Result<UpsertResult, Error> {
        self.boss
            .upsert_with(
                name,
                &target,
                &changes,
                Some(&mut *self.connection),
            )
            .await
    }

    /// [`PgBoss::flow`] on the caller's connection.
    pub async fn flow(&mut self, jobs: Vec<FlowJob>) -> Result<BTreeMap<String, JobId>, Error> {
        self.boss.flow_with(jobs, Some(&mut *self.connection)).await
    }

    /// [`PgBoss::schedule`] on the caller's connection.
    pub async fn schedule(
        &mut self,
        name: &str,
        cron: &str,
        data: impl Into<Option<Payload>>,
    ) -> Result<(), Error> {
        self.schedule_with(
            name,
            cron,
            data,
            ScheduleOptions::default(),
        )
        .await
    }

    /// [`PgBoss::schedule_with`] on the caller's connection.
    pub async fn schedule_with(
        &mut self,
        name: &str,
        cron: &str,
        data: impl Into<Option<Payload>>,
        options: ScheduleOptions,
    ) -> Result<(), Error> {
        self.boss
            .schedule_on(
                &mut self.connection,
                name,
                cron,
                data.into(),
                options,
            )
            .await
    }

    /// [`PgBoss::unschedule`] on the caller's connection.
    pub async fn unschedule(&mut self, name: &str, key: &str) -> Result<(), Error> {
        self.boss
            .unschedule_on(&mut self.connection, name, key)
            .await
    }

    /// [`PgBoss::find_job`] on the caller's connection, which sees its own uncommitted
    /// writes.
    pub async fn find_job(&mut self, name: &str, id: JobId) -> Result<Option<JobDetails>, Error> {
        self.boss.find_job_on(&mut self.connection, name, id).await
    }

    /// [`PgBoss::dependencies`] on the caller's connection.
    pub async fn dependencies(
        &mut self,
        name: &str,
        id: JobId,
        after: Option<&DependencyRef>,
        limit: Option<u32>,
    ) -> Result<Vec<DependencyRef>, Error> {
        let sql = flow_plan::get_dependencies(self.boss.schema());
        self.boss
            .dependency_refs(
                &mut self.connection,
                sql,
                name,
                id,
                after,
                limit,
            )
            .await
    }

    /// [`PgBoss::dependents`] on the caller's connection.
    pub async fn dependents(
        &mut self,
        name: &str,
        id: JobId,
        after: Option<&DependencyRef>,
        limit: Option<u32>,
    ) -> Result<Vec<DependencyRef>, Error> {
        let sql = flow_plan::get_dependents(self.boss.schema());
        self.boss
            .dependency_refs(
                &mut self.connection,
                sql,
                name,
                id,
                after,
                limit,
            )
            .await
    }
}

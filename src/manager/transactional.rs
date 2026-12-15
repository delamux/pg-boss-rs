use std::{collections::HashSet, future::Future, sync::Arc, time::Duration};

use serde_json::Value;

use crate::{
    Error, PgBoss,
    adapters::sql::{self, PgConnection, Postgres, Transaction},
    db::Statement,
    domain::{
        BatchTicket, CommandResponse, Job, JobId, JobRefs, QueueName, SessionId, WorkOptions,
        WorkerId, output_value, unaccounted,
    },
    plans::{
        jobs as plan,
        sql::{OPEN_BATCH, SESSION_ID},
    },
    work::worker::{HandlerError, Reply},
};

/// The transaction a transactional handler writes through; its work commits with the batch.
pub type JobTransaction = Transaction<'static, Postgres>;

/// Added to the jobs' expiration for the default transaction bound, so the worker's own timeout
/// fires first and the batch fails through the usual path.
const ROLLBACK_MARGIN: Duration = Duration::from_secs(5);
/// Past this, a transactional batch needs an explicit transaction timeout.
const LONG_EXPIRATION: Duration = Duration::from_secs(86_400);
/// Settings that bound a whole transaction from the database side, best first.
const TIMEOUT_SETTINGS: [&str; 2] = ["transaction_timeout", "idle_in_transaction_session_timeout"];

impl PgBoss {
    /// Like [`PgBoss::work`], but the handler and the batch's completion share one transaction:
    /// the handler gets it, writes through it, and hands it back. Returning `Err` (or dropping the
    /// transaction) rolls its writes back and fails the jobs as usual.
    ///
    /// The handler may settle jobs of its batch itself, through [`PgBoss::on`] on the transaction
    /// (`complete`, `fail`, `cancel` or `delete_job`): those keep the state and output it gave
    /// them, and the rest of the batch completes. Given plain ids, those settles are fenced to the
    /// attempts the batch was fetched at. A job that left the active state any other way while the
    /// handler ran lost its claim, and the whole batch rolls back.
    pub async fn work_transactional<H, Fut>(
        &self,
        name: &str,
        options: WorkOptions,
        handler: H,
    ) -> Result<WorkerId, Error>
    where
        H: Fn(Vec<Job>, JobTransaction) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(JobTransaction, Value), HandlerError>> + Send + 'static,
    {
        let queue = QueueName::try_from(name)?;
        let handler = Arc::new(handler);
        let boss = self.clone();
        let timeout = options.transaction_timeout;
        self.start_worker(
            name,
            options,
            Arc::new(move |jobs| {
                let (boss, handler, queue) = (
                    boss.clone(),
                    handler.clone(),
                    queue.clone(),
                );
                Box::pin(async move {
                    boss.run_transactional(&queue, jobs, timeout, handler.as_ref())
                        .await
                })
            }),
        )
    }

    async fn run_transactional<H, Fut>(
        &self,
        queue: &QueueName,
        jobs: Vec<Job>,
        timeout: Option<Duration>,
        handler: &H,
    ) -> Result<Reply, HandlerError>
    where
        H: Fn(Vec<Job>, JobTransaction) -> Fut,
        Fut: Future<Output = Result<(JobTransaction, Value), HandlerError>>,
    {
        let expiration = jobs.iter().map(Job::expire_in).max().unwrap_or_default();
        if expiration > LONG_EXPIRATION && timeout.is_none() {
            return Err(
                "transactional jobs with expiration above 24 hours require transaction_timeout"
                    .into(),
            );
        }
        let bound = timeout.unwrap_or(expiration + ROLLBACK_MARGIN);
        let setting = match bound.is_zero() {
            true => None,
            false => self.transaction_timeout_setting().await?,
        };
        let attempts = JobRefs::from(&jobs);
        let ids = attempts.ids();
        let mut transaction = sql::begin(self.pool()).await?;
        let batch = self
            .open_batch(
                &mut transaction,
                &jobs,
                setting.map(|setting| (setting, bound)),
            )
            .await?;
        let (mut transaction, output) = handler(jobs, transaction).await?;
        let output = (ids.len() == 1)
            .then_some(output)
            .and_then(|output| output_value(Some(output)));
        let cached = self.queue_cache(queue).await?;
        // Only jobs still active complete, so a job the handler already settled through its
        // transaction keeps the state and output it gave it.
        let completed: i64 = Statement::new(plan::complete_jobs(
            self.schema(),
            cached.table(),
            false,
            true,
        ))
        .bind(queue.as_str())
        .bind(&ids)
        .bind(output)
        .bind(attempts.fence())
        .fetch_scalar(&mut *transaction)
        .await?;
        let lost = unaccounted(
            &ids,
            u64::try_from(completed).unwrap_or_default(),
            &batch.settled_by_handler(),
        );
        if lost > 0 {
            // Dropping the transaction rolls the handler's writes back.
            return Err(claim_lost_message(lost, ids.len()).into());
        }
        sql::commit(transaction).await?;
        Ok(Reply::Committed)
    }

    /// Records the batch by the session its transaction runs on, so the handler's own settles
    /// through [`PgBoss::on`] are recognised, and applies the transaction bound when there is one.
    async fn open_batch(
        &self,
        transaction: &mut PgConnection,
        jobs: &[Job],
        bound: Option<(&'static str, Duration)>,
    ) -> Result<OpenBatch<'_>, Error> {
        let (pid, _): (i32, Option<String>) = Statement::new(OPEN_BATCH)
            .bind(bound.map(|(setting, _)| setting))
            .bind(
                bound
                    .map(|(_, bound)| i64::try_from(bound.as_millis()).unwrap_or(i64::MAX))
                    .unwrap_or_default(),
            )
            .fetch_one(transaction)
            .await?;
        let session = SessionId::from(pid);
        let ticket = self.with_handler_batches(|batches| {
            Some(batches.open(session, jobs.iter().map(Job::attempt)))
        });
        Ok(OpenBatch {
            boss: self,
            session,
            ticket,
        })
    }

    /// The session `connection` runs on when it may be settling jobs of a transactional batch
    /// open in this process, so the settle can be fenced and recorded as the handler's. `None`,
    /// with no round trip, for jobs no open batch holds.
    pub(crate) async fn batch_session(
        &self,
        connection: &mut PgConnection,
        jobs: &JobRefs,
    ) -> Result<Option<SessionId>, Error> {
        let ids = jobs.ids();
        match self.with_handler_batches(|batches| batches.claims_any(&ids)) {
            true => Statement::new(SESSION_ID)
                .fetch_scalar::<i32>(connection)
                .await
                .map(|pid| Some(SessionId::from(pid))),
            false => Ok(None),
        }
    }

    /// `jobs`, fenced to the attempts their batch holds when `session` is that batch's.
    pub(crate) fn fence_for_batch(&self, session: Option<SessionId>, jobs: JobRefs) -> JobRefs {
        match session {
            Some(session) => self
                .with_handler_batches(|batches| Some(batches.fence(session, jobs.clone())))
                .unwrap_or(jobs),
            None => jobs,
        }
    }

    /// Records a settle that ran on `session` as its batch's handler's own.
    pub(crate) fn record_batch_settle(
        &self,
        session: Option<SessionId>,
        response: &CommandResponse,
    ) {
        if let Some(session) = session {
            self.with_handler_batches(|batches| batches.record(session, response));
        }
    }

    /// The first setting this server knows that bounds a transaction, if any.
    async fn transaction_timeout_setting(&self) -> Result<Option<&'static str>, Error> {
        let known: (Option<String>, Option<String>) = Statement::new("SELECT current_setting('transaction_timeout', true), current_setting('idle_in_transaction_session_timeout', true)",)
        .fetch_one(&mut self.pool())
        .await?;
        Ok(match known {
            (Some(_), _) => Some(TIMEOUT_SETTINGS[0]),
            (None, Some(_)) => Some(TIMEOUT_SETTINGS[1]),
            (None, None) => None,
        })
    }
}

/// A transactional batch's registration, closed however the batch ends.
struct OpenBatch<'b> {
    boss: &'b PgBoss,
    session: SessionId,
    ticket: Option<BatchTicket>,
}

impl OpenBatch<'_> {
    /// Closes the batch, returning the jobs its handler settled through its transaction.
    fn settled_by_handler(&self) -> HashSet<JobId> {
        self.ticket
            .map(|ticket| {
                self.boss
                    .with_handler_batches(|batches| batches.close(self.session, ticket))
            })
            .unwrap_or_default()
    }
}

impl Drop for OpenBatch<'_> {
    fn drop(&mut self) {
        drop(self.settled_by_handler());
    }
}

/// Why a transactional batch rolled back when some of its claims were gone at completion.
fn claim_lost_message(lost: usize, total: usize) -> String {
    format!(
        "{lost} of {total} job(s) were no longer claimed by this worker when the handler returned, \
so the transaction was rolled back. Either something took the claim away (expiration, a heartbeat \
the database stopped seeing, an operator's cancel() or fail(), another instance's supervisor), or \
the handler settled the job with SQL of its own instead of complete(), fail(), cancel() or \
delete_job() on boss.on(&mut tx)"
    )
}

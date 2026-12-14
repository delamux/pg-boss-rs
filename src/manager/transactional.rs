use std::{future::Future, sync::Arc, time::Duration};

use serde_json::Value;
use sqlx::{PgConnection, Postgres, Transaction};
use uuid::Uuid;

use crate::{
    Error, PgBoss,
    db::safe,
    domain::{Job, JobRefs, QueueName, WorkOptions, output_value},
    plans::jobs as plan,
    worker::{HandlerError, Reply},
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
    pub async fn work_transactional<H, Fut>(
        &self,
        name: &str,
        options: WorkOptions,
        handler: H,
    ) -> Result<Uuid, Error>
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
        let mut transaction = self.pool().begin().await?;
        if let Some(setting) = setting {
            apply_timeout(&mut transaction, setting, bound).await?;
        }
        let (mut transaction, output) = handler(jobs, transaction).await?;
        let output = (ids.len() == 1)
            .then_some(output)
            .and_then(|output| output_value(Some(output)));
        let cached = self.queue_cache(queue).await?;
        let completed: i64 = sqlx::query_scalar(safe(plan::complete_jobs(
            self.schema(),
            cached.table(),
            false,
            true,
        )))
        .bind(queue.as_str())
        .bind(&ids)
        .bind(output)
        .bind(attempts.fence())
        .fetch_one(&mut *transaction)
        .await?;
        let lost = ids
            .len()
            .saturating_sub(usize::try_from(completed).unwrap_or_default());
        if lost > 0 {
            // Dropping the transaction rolls the handler's writes back.
            return Err(claim_lost_message(lost, ids.len()).into());
        }
        transaction.commit().await?;
        Ok(Reply::Committed)
    }

    /// The first setting this server knows that bounds a transaction, if any.
    async fn transaction_timeout_setting(&self) -> Result<Option<&'static str>, Error> {
        let known: (Option<String>, Option<String>) = sqlx::query_as(
            "SELECT current_setting('transaction_timeout', true), current_setting('idle_in_transaction_session_timeout', true)",
        )
        .fetch_one(self.pool())
        .await?;
        Ok(match known {
            (Some(_), _) => Some(TIMEOUT_SETTINGS[0]),
            (None, Some(_)) => Some(TIMEOUT_SETTINGS[1]),
            (None, None) => None,
        })
    }
}

/// Sets the bound for this transaction only, keeping a tighter one the connection already has.
async fn apply_timeout(
    connection: &mut PgConnection,
    setting: &str,
    bound: Duration,
) -> Result<(), Error> {
    sqlx::query(
        "SELECT set_config($1, LEAST($2::bigint, NULLIF((SELECT s.setting::bigint FROM pg_settings s WHERE s.name = $1), 0))::text, true)",
    )
    .bind(setting)
    .bind(i64::try_from(bound.as_millis()).unwrap_or(i64::MAX))
    .execute(connection)
    .await
    .map(drop)
    .map_err(Error::from)
}

/// Why a transactional batch rolled back when some of its claims were gone at completion.
fn claim_lost_message(lost: usize, total: usize) -> String {
    format!(
        "{lost} of {total} job(s) were no longer claimed by this worker when the handler returned, \
so the transaction was rolled back. Something took the claim away: expiration, a heartbeat the \
database stopped seeing, an operator's cancel() or fail(), another instance's supervisor, or SQL \
of the handler's own that settled the job"
    )
}

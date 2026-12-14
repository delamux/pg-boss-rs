use chrono::{DateTime, Utc};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::{
    Error, PgBoss,
    db::safe,
    domain::{QueueName, Recurrence, Schedule, Sending, WarningType, due_occurrences},
    manager::scheduled_job,
    plans::{jobs::insert_jobs, schedule as plan},
};

/// Runs a cron pass now and then every cron interval, until the client stops.
pub(crate) fn spawn(boss: PgBoss) -> JoinHandle<()> {
    let mut shutdown = boss.shutdown_signal();
    let every = boss.settings().cron_interval;
    tokio::spawn(async move {
        while !*shutdown.borrow() {
            if let Err(error) = cron_pass(&boss).await {
                boss.event_bus().error("cron", &error);
            }
            tokio::select! {
                () = tokio::time::sleep(every) => {}
                _ = shutdown.changed() => {}
            }
        }
    })
}

/// Every second, sends the due occurrences of schedules with second precision.
pub(crate) fn spawn_second_tick(boss: PgBoss) -> JoinHandle<()> {
    let mut shutdown = boss.shutdown_signal();
    tokio::spawn(async move {
        while !*shutdown.borrow() {
            if let Err(error) = second_tick(&boss).await {
                boss.event_bus().error("cron", &error);
            }
            tokio::select! {
                () = tokio::time::sleep(SECOND) => {}
                _ = shutdown.changed() => {}
            }
        }
    })
}

const SECOND: std::time::Duration = std::time::Duration::from_secs(1);

async fn second_tick(boss: &PgBoss) -> Result<(), Error> {
    let schedules = boss.second_precision_schedules().await?;
    if schedules.is_empty() {
        return Ok(());
    }
    let now: DateTime<Utc> = sqlx::query_scalar(safe(plan::database_now(boss.schema())))
        .fetch_one(boss.pool())
        .await?;
    for schedule in schedules {
        if let Err(error) = send_schedule(boss, &schedule, now).await {
            tracing::warn!(%error, queue = %schedule.name(), key = schedule.key(), "schedule skipped");
        }
    }
    Ok(())
}

/// Warns, at most hourly per schedule, that a stored schedule could not be sent.
async fn warn_invalid(boss: &PgBoss, schedule: &Schedule, error: &Error) {
    let subject = format!(
        "schedule:{}:{}:{}",
        schedule.name(),
        schedule.key(),
        schedule.cron()
    );
    if !boss.event_bus().warning_due(subject, INVALID_WARNING_EVERY) {
        return;
    }
    let message = format!(
        "Warning: schedule \"{}\" (key \"{}\") was skipped: {error}",
        schedule.name(),
        schedule.key()
    );
    let data = serde_json::json!({
        "queue": schedule.name().as_str(),
        "key": schedule.key(),
        "cron": schedule.cron(),
        "timezone": schedule.timezone(),
    });
    boss.raise_warning(
        WarningType::InvalidSchedule,
        &message,
        data,
    )
    .await;
}

const INVALID_WARNING_EVERY: std::time::Duration = std::time::Duration::from_secs(3600);

/// Compares this host's clock with the database's now and then every clock monitor interval,
/// warning when they drift a minute or more apart.
pub(crate) fn spawn_clock_monitor(boss: PgBoss) -> JoinHandle<()> {
    let mut shutdown = boss.shutdown_signal();
    let every = boss.settings().clock_monitor_interval;
    tokio::spawn(async move {
        while !*shutdown.borrow() {
            if let Err(error) = check_clock(&boss).await {
                boss.event_bus().error("cron", &error);
            }
            tokio::select! {
                () = tokio::time::sleep(every) => {}
                _ = shutdown.changed() => {}
            }
        }
    })
}

const SKEW_LIMIT: chrono::TimeDelta = chrono::TimeDelta::seconds(60);
const SKEW_MESSAGE: &str = "Warning: Clock skew between this instance and the database server. This will not break \
     scheduling, but is emitted any time the skew exceeds 60 seconds.";

async fn check_clock(boss: &PgBoss) -> Result<(), Error> {
    let _running = boss.activity().enter(crate::activity::Pass::ClockCheck);
    let database: DateTime<Utc> = sqlx::query_scalar(safe(plan::database_now(boss.schema())))
        .fetch_one(boss.pool())
        .await?;
    let skew = database - Utc::now();
    if skew.abs() >= SKEW_LIMIT {
        let seconds = skew.num_milliseconds() as f64 / 1000.0;
        boss.raise_warning(
            WarningType::ClockSkew,
            SKEW_MESSAGE,
            serde_json::json!({"seconds": seconds}),
        )
        .await;
    }
    Ok(())
}

/// Claims the cron pass for this interval and sends every schedule's due occurrences.
pub(crate) async fn cron_pass(boss: &PgBoss) -> Result<(), Error> {
    let _running = boss.activity().enter(crate::activity::Pass::Timekeeping);
    let (claimed, now): (bool, DateTime<Utc>) =
        sqlx::query_as(safe(plan::claim_cron(boss.schema())))
            .bind(boss.settings().cron_interval.as_secs_f64())
            .fetch_one(boss.pool())
            .await?;
    if !claimed {
        return Ok(());
    }
    send_due(boss, now).await
}

/// Sends the occurrences every schedule has due at `now`.
pub(crate) async fn send_due(boss: &PgBoss, now: DateTime<Utc>) -> Result<(), Error> {
    for schedule in boss.query_schedules(None, None, None, None).await? {
        if let Err(error) = send_schedule(boss, &schedule, now).await {
            warn_invalid(boss, &schedule, &error).await;
        }
    }
    Ok(())
}

async fn send_schedule(
    boss: &PgBoss,
    schedule: &Schedule,
    now: DateTime<Utc>,
) -> Result<(), Error> {
    let timezone = schedule
        .parsed_timezone()
        .ok_or_else(|| Error::InvalidTimezone(schedule.timezone().to_string()))?;
    let cron = Recurrence::stored(
        schedule.kind(),
        schedule.cron(),
        timezone,
    )?;
    let sending = Sending {
        timezone,
        missed: schedule.missed_policy(),
        precision: schedule.precision(),
    };
    let due = due_occurrences(&cron, sending, schedule.sent_on(), now);
    if due.is_empty() {
        return Ok(());
    }
    let queue = boss.queue_cache(schedule.name()).await?;
    let jobs = serde_json::Value::Array(due.iter().map(|_| scheduled_job(schedule)).collect());
    let schema = boss.schema();

    let mut transaction = boss.pool().begin().await?;
    let advanced: Option<i32> = sqlx::query_scalar(safe(plan::advance_cursor(schema)))
        .bind(schedule.name().as_str())
        .bind(schedule.key())
        .bind(schedule.sent_on())
        .bind(now)
        .fetch_optional(&mut *transaction)
        .await?;
    if advanced.is_none() {
        return Ok(());
    }
    let ids: Vec<Uuid> = sqlx::query_scalar(safe(insert_jobs(
        schema,
        queue.table(),
        queue.name(),
        queue.notify(),
    )))
    .bind(jobs.to_string())
    .fetch_all(&mut *transaction)
    .await?;
    if let Some(last) = ids.last() {
        sqlx::query(safe(plan::set_last_job(schema)))
            .bind(schedule.name().as_str())
            .bind(schedule.key())
            .bind(last)
            .execute(&mut *transaction)
            .await?;
    }
    transaction.commit().await?;
    wake(boss, schedule.name(), &ids);
    Ok(())
}

fn wake(boss: &PgBoss, name: &QueueName, ids: &[Uuid]) {
    if !ids.is_empty() {
        boss.wake_workers(name);
    }
}

impl PgBoss {
    /// Runs one cron pass now, if no other client ran one within the cron interval.
    pub async fn run_cron(&self) -> Result<(), Error> {
        cron_pass(self).await
    }
}

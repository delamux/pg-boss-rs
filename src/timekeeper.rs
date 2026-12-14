use std::{collections::HashMap, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Value, json};
use tokio::{task::JoinHandle, time::Instant};
use uuid::Uuid;

use crate::{
    Error, FetchOptions, PgBoss, QueueOptions,
    claim_timer::{self, Anchor},
    db::safe,
    domain::{
        QueueName, Recurrence, SEND_IT_QUEUE, SINGLETON_NEXT_SLOT, Schedule, SchedulePrecision,
        Sending, WarningType, claim_retry_delay, due_occurrences, next_slot_payload,
        occurrence_key, throttle_slot,
    },
    manager::{job_from_options, scheduled_job},
    plans::{jobs::insert_jobs, schedule as plan},
    telemetry::{Attempted, Operation, conventions::attach_carrier},
};

/// Most batches of [`SEND_IT_QUEUE`] one pass forwards, so a backlog cannot hold the pass.
const SEND_IT_DRAIN_BATCHES: usize = 20;
/// Jobs of [`SEND_IT_QUEUE`] forwarded per batch.
const SEND_IT_DRAIN_BATCH_SIZE: u32 = 50;
/// How often the claim holder sends the schedules with second precision.
const SECOND: Duration = Duration::from_secs(1);

/// Runs the cron pass now and then whenever its claim timer says, until the client stops. The
/// client whose claim wins holds the interval: besides the pass, it sends the schedules with
/// second precision every second until the interval runs out. A refused client retries once the
/// winner's interval has run out.
pub(crate) fn spawn(boss: PgBoss) -> JoinHandle<()> {
    let interval = boss.settings().cron_interval;
    claim_timer::spawn(
        boss,
        "cron",
        interval,
        Duration::ZERO,
        |boss| async move {
            let claim = cron_pass(&boss).await?;
            if claim.claimed {
                hold_lease(&boss, &claim).await;
            }
            Ok(Some(claim.anchor))
        },
    )
}

/// What a cron claim found.
struct CronClaim {
    claimed: bool,
    /// The database's time when the claim returned.
    database_now: DateTime<Utc>,
    anchor: Anchor,
}

impl CronClaim {
    /// The database's time now, read from the claim's and the time since.
    fn database_time(&self) -> DateTime<Utc> {
        let since = TimeDelta::from_std(self.anchor.claimed_at.elapsed()).unwrap_or_default();
        self.database_now + since
    }

    fn lease_until(&self) -> Instant {
        self.anchor.claimed_at + self.anchor.wait
    }
}

/// Sends the second-precision schedules every second while the claim holds the interval. They
/// are read once, and each one's cursor is kept from its own sends.
async fn hold_lease(boss: &PgBoss, claim: &CronClaim) {
    let mut schedules = match boss.second_precision_schedules().await {
        Ok(schedules) => schedules,
        Err(error) => return boss.event_bus().error("cron", &error),
    };
    let mut shutdown = boss.shutdown_signal();
    let mut next = Instant::now() + SECOND;
    while !schedules.is_empty() && next < claim.lease_until() && !*shutdown.borrow() {
        tokio::select! {
            () = tokio::time::sleep_until(next) => {}
            _ = shutdown.changed() => return,
        }
        next += SECOND;
        let now = claim.database_time();
        for schedule in &mut schedules {
            match send_schedule(boss, schedule, now).await {
                Ok(Cursor::Moved(sent_on)) => schedule.sent_on = Some(sent_on),
                Ok(Cursor::Unchanged) => {}
                Ok(Cursor::Lost) => {
                    if let Ok(Some(fresh)) = boss
                        .get_schedule(schedule.name().as_str(), schedule.key())
                        .await
                    {
                        *schedule = fresh;
                    }
                }
                Err(error) => warn_invalid(boss, schedule, &error).await,
            }
        }
        schedules.retain(|schedule| schedule.precision() == SchedulePrecision::Second);
    }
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
    let data = json!({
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

const INVALID_WARNING_EVERY: Duration = Duration::from_secs(3600);

/// Compares this client's clock with the database's now and then every clock monitor interval,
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

const SKEW_LIMIT: TimeDelta = TimeDelta::seconds(60);
const SKEW_MESSAGE: &str = "Warning: Clock skew between this instance and the database server. This will not break \
     scheduling, but is emitted any time the skew exceeds 60 seconds.";

async fn check_clock(boss: &PgBoss) -> Result<(), Error> {
    let _running = boss.activity().enter(crate::activity::Pass::ClockCheck);
    let database: DateTime<Utc> = sqlx::query_scalar(safe(plan::database_now(boss.schema())))
        .fetch_one(boss.pool())
        .await?;
    let skew = database - boss.clock().now();
    if skew.abs() >= SKEW_LIMIT {
        let seconds = skew.num_milliseconds() as f64 / 1000.0;
        boss.raise_warning(
            WarningType::ClockSkew,
            SKEW_MESSAGE,
            json!({"seconds": seconds}),
        )
        .await;
    }
    Ok(())
}

/// Claims the cron pass for this interval and, when claimed, sends every schedule's due
/// occurrences and forwards what older releases left on [`SEND_IT_QUEUE`].
async fn cron_pass(boss: &PgBoss) -> Result<CronClaim, Error> {
    let _running = boss.activity().enter(crate::activity::Pass::Timekeeping);
    ensure_send_it_queue(boss).await?;
    let interval = boss.settings().cron_interval;
    let (claimed, database_now, elapsed): (bool, DateTime<Utc>, Option<f64>) =
        sqlx::query_as(safe(plan::claim_cron(boss.schema())))
            .bind(interval.as_secs_f64())
            .fetch_one(boss.pool())
            .await?;
    let wait = match claimed {
        true => interval,
        false => claim_retry_delay(interval, elapsed),
    };
    let claim = CronClaim {
        claimed,
        database_now,
        anchor: Anchor::now(wait),
    };
    if claimed {
        send_due(boss, database_now).await?;
        if !boss.is_stopped()
            && let Err(error) = drain_send_it(boss).await
        {
            boss.event_bus().error("cron", &error);
        }
    }
    Ok(claim)
}

/// Creates [`SEND_IT_QUEUE`] if this client has not seen it.
async fn ensure_send_it_queue(boss: &PgBoss) -> Result<(), Error> {
    let name = QueueName::try_from(SEND_IT_QUEUE)?;
    match boss.queue_cache(&name).await {
        Err(Error::QueueNotFound(_)) => {
            boss.create_queue(
                SEND_IT_QUEUE,
                QueueOptions::builder().build()?,
            )
            .await
        }
        other => other.map(|_| ()),
    }
}

/// Sends the occurrences every schedule has due at `now`.
async fn send_due(boss: &PgBoss, now: DateTime<Utc>) -> Result<(), Error> {
    for schedule in boss.query_schedules(None, None, None, None).await? {
        if let Err(error) = send_schedule(boss, &schedule, now).await {
            warn_invalid(boss, &schedule, &error).await;
        }
    }
    Ok(())
}

/// What a send did to a schedule's cursor.
enum Cursor {
    /// Nothing was due.
    Unchanged,
    /// This pass claimed the occurrences up to the new cursor.
    Moved(DateTime<Utc>),
    /// Another pass moved the cursor first.
    Lost,
}

/// What the cron statement answered: whether it claimed, the eligible jobs its queue refused, and
/// the ones it took.
type SentRow = (bool, Vec<Uuid>, Vec<Uuid>);

async fn send_schedule(
    boss: &PgBoss,
    schedule: &Schedule,
    now: DateTime<Utc>,
) -> Result<Cursor, Error> {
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
        return Ok(Cursor::Unchanged);
    }
    let queue = boss.queue_cache(schedule.name()).await?;
    let jobs: Vec<Value> = due
        .iter()
        .map(|occurrence| occurrence_job(schedule, sending.precision, *occurrence))
        .collect();
    let sql = plan::send_scheduled_jobs(
        boss.schema(),
        queue.table(),
        queue.name(),
        queue.notify(),
    );
    let (claimed, refused, inserted): SentRow = boss
        .telemetry()
        .send(
            Operation::Send,
            None,
            Attempted::Jobs(jobs.len()),
            |(_, _, inserted): &SentRow| inserted.clone(),
            |carrier| {
                let mut payload = Value::Array(jobs.clone());
                attach_carrier(&mut payload, carrier.as_ref());
                async move {
                    sqlx::query_as(safe(sql))
                        .bind(schedule.name().as_str())
                        .bind(schedule.key())
                        .bind(schedule.sent_on())
                        .bind(now)
                        .bind(payload.to_string())
                        .fetch_one(boss.pool())
                        .await
                        .map_err(Error::from)
                }
            },
        )
        .await?;
    if !claimed {
        return Ok(Cursor::Lost);
    }
    let resent = match wants_next_slot(schedule) {
        true => send_next_slot(boss, schedule, &jobs, &refused, now).await?,
        false => Vec::new(),
    };
    let last = jobs
        .iter()
        .rev()
        .filter_map(job_id)
        .find(|id| inserted.contains(id))
        .or_else(|| resent.last().copied());
    if let Some(last) = last {
        set_last_job(
            boss,
            schedule.name(),
            schedule.key(),
            last,
        )
        .await?;
    }
    wake(boss, schedule.name(), &inserted);
    Ok(Cursor::Moved(now))
}

/// The job one occurrence sends. A minute-precision job also names the throttle slot and key its
/// occurrence is filed under on [`SEND_IT_QUEUE`].
fn occurrence_job(
    schedule: &Schedule,
    precision: SchedulePrecision,
    occurrence: DateTime<Utc>,
) -> Value {
    let mut job = scheduled_job(schedule);
    if let Some(fields) = job.as_object_mut() {
        fields.insert("id".into(), json!(Uuid::new_v4()));
        fields.insert("occurrence".into(), json!(occurrence));
        if precision == SchedulePrecision::Minute {
            fields.insert(
                "slot".into(),
                json!(throttle_slot(occurrence)),
            );
            fields.insert(
                "bridgeKey".into(),
                json!(occurrence_key(
                    schedule.name().as_str(),
                    schedule.key()
                )),
            );
        }
    }
    job
}

fn job_id(job: &Value) -> Option<Uuid> {
    job.get("id")
        .and_then(Value::as_str)
        .and_then(|id| id.parse().ok())
}

fn wants_next_slot(schedule: &Schedule) -> bool {
    schedule
        .options()
        .and_then(|options| options.get(SINGLETON_NEXT_SLOT))
        .and_then(Value::as_bool)
        .unwrap_or_default()
}

/// Sends the jobs a throttle slot refused again, for the next slot. Returns the ids it inserted.
async fn send_next_slot(
    boss: &PgBoss,
    schedule: &Schedule,
    jobs: &[Value],
    refused: &[Uuid],
    now: DateTime<Utc>,
) -> Result<Vec<Uuid>, Error> {
    let retries: Vec<Value> = jobs
        .iter()
        .filter(|job| job_id(job).is_some_and(|id| refused.contains(&id)))
        .filter_map(|job| next_slot_payload(job, now.timestamp_millis()))
        .map(|mut job| {
            if let Some(fields) = job.as_object_mut() {
                fields.remove("id");
            }
            job
        })
        .collect();
    if retries.is_empty() {
        return Ok(Vec::new());
    }
    insert(
        boss,
        schedule.name(),
        Value::Array(retries),
    )
    .await
}

async fn insert(boss: &PgBoss, name: &QueueName, payload: Value) -> Result<Vec<Uuid>, Error> {
    let queue = boss.queue_cache(name).await?;
    let ids: Vec<Uuid> = sqlx::query_scalar(safe(insert_jobs(
        boss.schema(),
        queue.table(),
        queue.name(),
        queue.notify(),
    )))
    .bind(payload.to_string())
    .fetch_all(boss.pool())
    .await?;
    wake(boss, name, &ids);
    Ok(ids)
}

async fn set_last_job(boss: &PgBoss, name: &QueueName, key: &str, id: Uuid) -> Result<(), Error> {
    sqlx::query(safe(plan::set_last_job(boss.schema())))
        .bind(name.as_str())
        .bind(key)
        .bind(id)
        .execute(boss.pool())
        .await?;
    Ok(())
}

/// Forwards what instances on a release before 12.40 queued on [`SEND_IT_QUEUE`] and left there,
/// which no worker on this release fetches, then completes it.
async fn drain_send_it(boss: &PgBoss) -> Result<(), Error> {
    let batch = FetchOptions::builder()
        .batch_size(SEND_IT_DRAIN_BATCH_SIZE)
        .build()?;
    for _ in 0..SEND_IT_DRAIN_BATCHES {
        let jobs = boss.fetch(SEND_IT_QUEUE, batch.clone()).await?;
        if jobs.is_empty() || boss.is_stopped() {
            return Ok(());
        }
        let mut latest: HashMap<(QueueName, String), (Option<String>, Uuid)> = HashMap::new();
        for job in &jobs {
            match forward(boss, job.data()).await {
                Ok(Some((schedule, slot, id))) => {
                    let current = latest.get(&schedule).map(|(slot, _)| slot.clone());
                    if later_slot(
                        slot.as_deref(),
                        current.as_ref().map(Option::as_deref),
                    ) {
                        latest.insert(schedule, (slot, id));
                    }
                }
                Ok(None) => {}
                Err(error) => boss.event_bus().error("cron", &error),
            }
        }
        let ids: Vec<Uuid> = jobs.iter().map(|job| job.id()).collect();
        boss.complete(SEND_IT_QUEUE, ids, None).await?;
        for ((name, key), (_, id)) in latest {
            set_last_job(boss, &name, &key, id).await?;
        }
        if jobs.len() < SEND_IT_DRAIN_BATCH_SIZE as usize {
            return Ok(());
        }
    }
    Ok(())
}

/// Whether `slot` comes after `current`, if any. An absent slot was filed by an older instance
/// from its own clock for the slot the pass ran in, which no catch-up slot follows.
fn later_slot(slot: Option<&str>, current: Option<Option<&str>>) -> bool {
    match (slot, current) {
        (_, None) | (None, _) => true,
        (Some(_), Some(None)) => false,
        (Some(slot), Some(Some(current))) => slot > current,
    }
}

/// Sends the request one send-it job describes. Returns the schedule it came from, its slot and
/// the job sent, when the request names its schedule's key and its queue took the job.
async fn forward(
    boss: &PgBoss,
    request: &Value,
) -> Result<
    Option<(
        (QueueName, String),
        Option<String>,
        Uuid,
    )>,
    Error,
> {
    let name = request
        .get("name")
        .and_then(Value::as_str)
        .map(QueueName::try_from)
        .transpose()?
        .ok_or(Error::InvalidOption {
            option: "name",
            rule: "a send-it request must name its queue",
        })?;
    let job = job_from_options(
        request.get("options"),
        request.get("data"),
    );
    let sent = insert(boss, &name, Value::Array(vec![job])).await?;
    let key = request
        .get("key")
        .and_then(Value::as_str)
        .map(str::to_string);
    let slot = request
        .get("slot")
        .and_then(Value::as_str)
        .map(str::to_string);
    Ok(sent
        .first()
        .copied()
        .zip(key)
        .map(|(id, key)| ((name, key), slot, id)))
}

fn wake(boss: &PgBoss, name: &QueueName, ids: &[Uuid]) {
    if !ids.is_empty() {
        boss.wake_workers(name);
    }
}

impl PgBoss {
    /// Runs one cron pass now, if no other client ran one within the cron interval.
    pub async fn run_cron(&self) -> Result<(), Error> {
        cron_pass(self).await.map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_latest_slot_wins_and_a_missing_one_is_the_latest() {
        assert!(later_slot(
            Some("2026-01-01 00:01:00"),
            None
        ));
        assert!(later_slot(
            Some("2026-01-01 00:01:00"),
            Some(Some("2026-01-01 00:00:00"))
        ));
        assert!(!later_slot(
            Some("2026-01-01 00:00:00"),
            Some(Some("2026-01-01 00:01:00"))
        ));
        assert!(later_slot(
            None,
            Some(Some("2026-01-01 00:01:00"))
        ));
        assert!(!later_slot(
            Some("2026-01-01 00:01:00"),
            Some(None)
        ));
    }
}

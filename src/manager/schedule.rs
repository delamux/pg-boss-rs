use serde_json::{Map, Value, json};

use crate::{
    Error, Payload, PgBoss,
    db::{Db, Statement},
    domain::{
        JobId, Page, PreviewOptions, QueueName, Recurrence, SINGLETON_NEXT_SLOT, Schedule,
        ScheduleExpression, ScheduleKind, ScheduleOptions, SchedulePrecision, Timestamp,
    },
    plans::{jobs::job_payload, schedule as plan},
};

const SCHEDULE_QUEUE_KEY: &str = "schedule_name_fkey";
/// Keys of the stored options that describe the schedule rather than its jobs.
/// Stored options that describe the schedule, never the jobs it sends. `db` is written by
/// releases before 12.37.
const SCHEDULE_ONLY_KEYS: [&str; 6] = ["tz", "key", "missed", "precision", "id", "db"];

type ScheduleRow = (
    String,
    String,
    String,
    Option<String>,
    Option<Value>,
    Option<Value>,
    Timestamp,
    Timestamp,
    Option<Timestamp>,
    Option<JobId>,
    String,
);

impl PgBoss {
    /// Sends a job to a queue at every occurrence of a cron expression or an iCalendar recurrence
    /// rule (`FREQ=DAILY;BYHOUR=9`, with optional DTSTART, RDATE and EXDATE lines). Scheduling the
    /// same queue and key again replaces the schedule. See [`PgBoss::schedule_with`] to set a
    /// key, a time zone or send options.
    ///
    /// ```no_run
    /// # async fn example(boss: pg_boss::PgBoss) -> Result<(), pg_boss::Error> {
    /// use serde_json::json;
    ///
    /// boss.schedule("reports", "0 9 * * 1-5", None).await?; // weekdays at 09:00 UTC
    /// boss.schedule("billing", "FREQ=MONTHLY;BYMONTHDAY=1;BYHOUR=6", json!({ "kind": "invoice" }))
    ///     .await?;
    /// # Ok(()) }
    /// ```
    pub async fn schedule(
        &self,
        name: &str,
        cron: &str,
        data: impl Into<Option<Payload>>,
    ) -> Result<(), Error> {
        let options = ScheduleOptions {
            data: data.into(),
            ..ScheduleOptions::default()
        };
        self.schedule_with(name, cron, options).await
    }

    /// Like [`PgBoss::schedule`], with the payload and the rest in `options`.
    pub async fn schedule_with(
        &self,
        name: &str,
        cron: &str,
        options: ScheduleOptions,
    ) -> Result<(), Error> {
        self.schedule_on(&mut self.pool(), name, cron, options)
            .await
    }

    pub(crate) async fn schedule_on(
        &self,
        db: &mut impl Db,
        name: &str,
        cron: &str,
        options: ScheduleOptions,
    ) -> Result<(), Error> {
        let name = QueueName::try_from(name)?;
        let timezone = options.timezone.unwrap_or_default();
        let recurrence = ScheduleExpression::parse(cron, timezone)?;
        if recurrence.kind() == ScheduleKind::Rrule
            && recurrence
                .upcoming(timezone, self.clock().now(), 1)
                .is_empty()
        {
            return Err(Error::InvalidCron(format!(
                "{cron}: the rule has no occurrences left"
            )));
        }
        Statement::new(plan::upsert(self.schema()))
            .bind(name.as_str())
            .bind(&options.key)
            .bind(recurrence.as_str())
            .bind(options.timezone_name())
            .bind(options.data.clone().filter(|value| !value.is_null()))
            .bind(stored_options(&options))
            .bind(recurrence.kind().as_str())
            .execute(db)
            .await
            .map(drop)
            .map_err(|error| match error.constraint() {
                Some(SCHEDULE_QUEUE_KEY) => Error::QueueNotFound(name.to_string()),
                _ => error,
            })
    }

    /// Removes a queue's schedule with this key; `""` is the default key.
    pub async fn unschedule(&self, name: &str, key: &str) -> Result<(), Error> {
        self.unschedule_on(&mut self.pool(), name, key).await
    }

    pub(crate) async fn unschedule_on(
        &self,
        db: &mut impl Db,
        name: &str,
        key: &str,
    ) -> Result<(), Error> {
        let name = QueueName::try_from(name)?;
        Statement::new(plan::delete(self.schema()))
            .bind(name.as_str())
            .bind(key)
            .execute(db)
            .await
            .map(drop)
    }

    /// Lists schedules ordered by queue then key. The page cursor is a `(queue, key)` pair; with
    /// no limit, the page holds every schedule after it.
    pub async fn schedules(&self, page: Page<(String, String)>) -> Result<Vec<Schedule>, Error> {
        self.query_schedules(None, None, &page).await
    }

    /// Lists one queue's schedules ordered by key, like [`PgBoss::schedules`].
    pub async fn queue_schedules(
        &self,
        name: &str,
        page: Page<(String, String)>,
    ) -> Result<Vec<Schedule>, Error> {
        self.query_schedules(Some(name), None, &page).await
    }

    /// Returns a queue's schedule with this key, if there is one.
    pub async fn find_schedule(&self, name: &str, key: &str) -> Result<Option<Schedule>, Error> {
        Ok(self
            .query_schedules(
                Some(name),
                Some(key),
                &Page::default().limit(1),
            )
            .await?
            .pop())
    }

    pub(crate) async fn query_schedules(
        &self,
        name: Option<&str>,
        key: Option<&str>,
        page: &Page<(String, String)>,
    ) -> Result<Vec<Schedule>, Error> {
        let name = name.map(QueueName::try_from).transpose()?;
        let rows: Vec<ScheduleRow> = Statement::new(plan::list(self.schema()))
            .bind(name.as_ref().map(QueueName::as_str))
            .bind(key)
            .bind(page.cursor().map(|(name, _)| name.as_str()))
            .bind(page.cursor().map(|(_, key)| key.as_str()))
            .bind(page.size().map(i64::from))
            .fetch_all(&mut self.pool())
            .await?;
        rows.into_iter().map(schedule_from_row).collect()
    }

    /// Schedules that send every occurrence, which the per-second tick serves.
    pub(crate) async fn second_precision_schedules(&self) -> Result<Vec<Schedule>, Error> {
        let rows: Vec<ScheduleRow> = Statement::new(plan::list_second_precision(
            self.schema(),
        ))
        .fetch_all(&mut self.pool())
        .await?;
        rows.into_iter().map(schedule_from_row).collect()
    }

    /// The next five occurrences of a cron expression or recurrence rule from now, in UTC,
    /// without scheduling anything. See [`PgBoss::preview_schedule_with`] for another time zone,
    /// start or count.
    pub fn preview_schedule(&self, cron: &str) -> Result<Vec<Timestamp>, Error> {
        self.preview_schedule_with(cron, PreviewOptions::default())
    }

    /// The occurrences of a cron expression or recurrence rule `options` asks for, without
    /// scheduling anything. A finite rule may have fewer.
    pub fn preview_schedule_with(
        &self,
        cron: &str,
        options: PreviewOptions,
    ) -> Result<Vec<Timestamp>, Error> {
        let timezone = options.zone();
        let recurrence = ScheduleExpression::parse(cron, timezone)?;
        let count = options.occurrences()?;
        Ok(recurrence.upcoming(
            timezone,
            options.start().unwrap_or_else(|| self.clock().now()),
            count,
        ))
    }
}

fn schedule_from_row(row: ScheduleRow) -> Result<Schedule, Error> {
    let (
        name,
        key,
        cron,
        timezone,
        data,
        options,
        created_on,
        updated_on,
        sent_on,
        last_job_id,
        kind,
    ) = row;
    Ok(Schedule {
        name: QueueName::try_from(name)?,
        key,
        cron,
        timezone: timezone
            .unwrap_or_else(|| crate::domain::schedule_default_timezone().to_string()),
        data,
        options,
        created_on,
        updated_on,
        sent_on,
        last_job_id,
        kind: ScheduleKind::from_stored(&kind),
    })
}

/// Options as pg-boss stores them: the job options in their camelCase keys, beside the
/// schedule's own `tz`, `key` and `missed`.
fn stored_options(options: &ScheduleOptions) -> Value {
    let mut stored = match job_payload(None, &options.send, None) {
        Value::Object(map) => map,
        _ => Map::new(),
    };
    stored.insert(
        "tz".into(),
        json!(options.timezone_name()),
    );
    stored.insert("key".into(), json!(options.key));
    stored.insert(
        "missed".into(),
        json!(options.missed.as_str()),
    );
    if options
        .send
        .throttle
        .is_some_and(|throttle| throttle.next_slot)
    {
        stored.insert(SINGLETON_NEXT_SLOT.into(), json!(true));
    }
    if options.precision == SchedulePrecision::Second {
        stored.insert(
            "precision".into(),
            json!(options.precision.as_str()),
        );
    }
    Value::Object(stored)
}

/// The job payload a schedule sends: its stored job options and its data.
pub(crate) fn scheduled_job(schedule: &Schedule) -> Value {
    job_from_options(
        schedule.options.as_ref(),
        schedule.data.as_ref(),
    )
}

/// The job payload of stored schedule `options` and `data`, without the schedule's own options.
pub(crate) fn job_from_options(options: Option<&Value>, data: Option<&Value>) -> Value {
    let mut job: Map<String, Value> = options
        .and_then(Value::as_object)
        .map(|options| {
            options
                .iter()
                .filter(|(key, _)| !SCHEDULE_ONLY_KEYS.contains(&key.as_str()))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect()
        })
        .unwrap_or_default();
    if let Some(data) = data {
        job.insert("data".into(), data.clone());
    }
    Value::Object(job)
}

use std::{str::FromStr, time::Duration};

use chrono::{DateTime, DurationRound, Utc};
use chrono_tz::Tz;
use croner::{Cron, parser::CronParser};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{
    QueueName, RecurrenceRule, SendOptions, queue_name::is_object_name, recurrence::is_rule,
};
use crate::Error;

/// Timezone schedules use when none is given.
pub(crate) const DEFAULT_TIMEZONE: &str = "UTC";
/// How far back a cron pass looks for occurrences it has not sent.
pub(crate) const OCCURRENCE_WINDOW: Duration = Duration::from_secs(60);

/// The queue releases before 12.40 file schedule occurrences on. Kept, without a worker, so the
/// cron pass can file completed bridge rows there and drain what older instances queue.
pub(crate) const SEND_IT_QUEUE: &str = "__pgboss__send-it";

/// The throttle slot an instant falls in, as the UTC wall time `singleton_on` holds: the start
/// of its [`OCCURRENCE_WINDOW`].
pub(crate) fn throttle_slot(instant: DateTime<Utc>) -> String {
    let width = i64::try_from(OCCURRENCE_WINDOW.as_secs()).unwrap_or(i64::MAX);
    let floored = instant.timestamp().div_euclid(width) * width;
    DateTime::from_timestamp(floored, 0)
        .unwrap_or(instant)
        .format(SLOT_FORMAT)
        .to_string()
}

const SLOT_FORMAT: &str = "%Y-%m-%d %H:%M:%S";

/// The singleton key an occurrence is filed under on [`SEND_IT_QUEUE`]. The name's underscores
/// are escaped, so the first unescaped `__` is the separator and no two (name, key) pairs share
/// a key; names without underscores keep the key older releases wrote.
pub(crate) fn occurrence_key(name: &str, key: &str) -> String {
    format!("{}__{key}", name.replace('_', "\\_"))
}

/// The payload of a scheduled job a throttle slot refused, sent again for the next slot the way
/// `send` does with `singleton_next_slot`: it starts then, offset into that slot. `None` for a
/// job with no throttle.
pub(crate) fn next_slot_payload(job: &Value, now_millis: i64) -> Option<Value> {
    let seconds = job.get(SINGLETON_SECONDS).and_then(Value::as_u64)?;
    let delay = super::debounce_delay_seconds(seconds, now_millis);
    let mut next = job.as_object()?.clone();
    next.insert(
        START_AFTER.into(),
        json!(format!("{} milliseconds", delay * 1000)),
    );
    next.insert(SINGLETON_OFFSET.into(), json!(seconds));
    Some(Value::Object(next))
}

const SINGLETON_SECONDS: &str = "singletonSeconds";
const SINGLETON_OFFSET: &str = "singletonOffset";
const START_AFTER: &str = "startAfter";
/// The stored option that asks a refused job to go to the next throttle slot.
pub(crate) const SINGLETON_NEXT_SLOT: &str = "singletonNextSlot";

/// A validated cron expression, with an optional leading seconds field.
#[derive(Debug, Clone)]
pub struct CronExpression {
    text: String,
    cron: Cron,
}

impl CronExpression {
    /// The expression as written.
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// Occurrences after `after` and up to `until`, in order, read in `timezone`.
    pub(crate) fn occurrences(
        &self,
        timezone: Tz,
        after: DateTime<Utc>,
        until: DateTime<Utc>,
    ) -> Vec<DateTime<Utc>> {
        self.cron
            .iter_after(after.with_timezone(&timezone))
            .map(|occurrence| occurrence.with_timezone(&Utc))
            .take_while(|occurrence| *occurrence <= until)
            .collect()
    }

    /// The last occurrence at or before `before`, read in `timezone`.
    pub(crate) fn previous(&self, timezone: Tz, before: DateTime<Utc>) -> Option<DateTime<Utc>> {
        self.cron
            .find_previous_occurrence(&before.with_timezone(&timezone), true)
            .ok()
            .map(|occurrence| occurrence.with_timezone(&Utc))
    }
}

/// What a schedule's expression is written in.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ScheduleKind {
    /// A cron expression, five or six fields.
    #[default]
    Cron,
    /// An iCalendar recurrence rule.
    Rrule,
}

impl ScheduleKind {
    /// The kind as pg-boss stores it.
    pub fn as_str(self) -> &'static str {
        match self {
            ScheduleKind::Cron => "cron",
            ScheduleKind::Rrule => "rrule",
        }
    }

    /// Reads a stored kind; anything but a rule is cron, the column's default.
    pub(crate) fn from_stored(kind: &str) -> Self {
        [ScheduleKind::Rrule]
            .into_iter()
            .find(|candidate| candidate.as_str() == kind)
            .unwrap_or_default()
    }
}

/// A schedule's expression, parsed: cron or a recurrence rule.
#[derive(Debug, Clone)]
pub(crate) enum Recurrence {
    Cron(Box<CronExpression>),
    Rule(RecurrenceRule),
}

impl Recurrence {
    /// Reads `expression` as a recurrence rule when it looks like one, otherwise as cron.
    pub(crate) fn parse(expression: &str, timezone: Tz) -> Result<Self, Error> {
        match is_rule(expression) {
            true => RecurrenceRule::parse(expression, timezone).map(Recurrence::Rule),
            false => {
                CronExpression::try_from(expression).map(|cron| Recurrence::Cron(Box::new(cron)))
            }
        }
    }

    /// Reads a stored expression by its stored kind.
    pub(crate) fn stored(
        kind: ScheduleKind,
        expression: &str,
        timezone: Tz,
    ) -> Result<Self, Error> {
        match kind {
            ScheduleKind::Rrule => {
                RecurrenceRule::parse(expression, timezone).map(Recurrence::Rule)
            }
            ScheduleKind::Cron => {
                CronExpression::try_from(expression).map(|cron| Recurrence::Cron(Box::new(cron)))
            }
        }
    }

    pub(crate) fn as_str(&self) -> &str {
        match self {
            Recurrence::Cron(cron) => cron.as_str(),
            Recurrence::Rule(rule) => rule.as_str(),
        }
    }

    pub(crate) fn kind(&self) -> ScheduleKind {
        match self {
            Recurrence::Cron(_) => ScheduleKind::Cron,
            Recurrence::Rule(_) => ScheduleKind::Rrule,
        }
    }

    /// Occurrences after `after` and up to `until`, in order.
    pub(crate) fn occurrences(
        &self,
        timezone: Tz,
        after: DateTime<Utc>,
        until: DateTime<Utc>,
    ) -> Vec<DateTime<Utc>> {
        match self {
            Recurrence::Cron(cron) => cron.occurrences(timezone, after, until),
            Recurrence::Rule(rule) => rule.occurrences(timezone, after, until),
        }
    }

    /// The last occurrence after `since` and at or before `before`.
    pub(crate) fn previous(
        &self,
        timezone: Tz,
        since: DateTime<Utc>,
        before: DateTime<Utc>,
    ) -> Option<DateTime<Utc>> {
        match self {
            Recurrence::Cron(cron) => cron
                .previous(timezone, before)
                .filter(|occurrence| *occurrence > since),
            Recurrence::Rule(rule) => rule.previous(timezone, since, before),
        }
    }

    /// The next `count` occurrences after `from`.
    pub(crate) fn upcoming(
        &self,
        timezone: Tz,
        from: DateTime<Utc>,
        count: usize,
    ) -> Vec<DateTime<Utc>> {
        match self {
            Recurrence::Cron(cron) => cron
                .cron
                .iter_after(from.with_timezone(&timezone))
                .take(count)
                .map(|occurrence| occurrence.with_timezone(&Utc))
                .collect(),
            Recurrence::Rule(rule) => rule.upcoming(timezone, from, count),
        }
    }
}

impl PartialEq for CronExpression {
    fn eq(&self, other: &Self) -> bool {
        self.text == other.text
    }
}

impl Eq for CronExpression {}

impl TryFrom<&str> for CronExpression {
    type Error = Error;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        let text = value.trim();
        Some(text)
            .filter(|text| !text.is_empty())
            .and_then(|text| CronParser::new().parse(text).ok())
            .map(|cron| Self {
                text: text.to_string(),
                cron,
            })
            .ok_or_else(|| Error::InvalidCron(value.to_string()))
    }
}

/// What to send for occurrences that fell in a gap between cron passes, such as downtime.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum MissedPolicy {
    /// Send nothing for them.
    #[default]
    Skip,
    /// Send one job for the latest of them.
    Once,
}

impl MissedPolicy {
    /// Every policy.
    pub const ALL: [MissedPolicy; 2] = [MissedPolicy::Skip, MissedPolicy::Once];

    /// The policy as pg-boss stores it.
    pub fn as_str(self) -> &'static str {
        match self {
            MissedPolicy::Skip => "skip",
            MissedPolicy::Once => "once",
        }
    }
}

impl FromStr for MissedPolicy {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|policy| policy.as_str() == value)
            .ok_or(Error::InvalidOption {
                option: "missed",
                rule: "must be skip or once",
            })
    }
}

/// How finely a schedule sends the occurrences of an expression with a seconds field.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SchedulePrecision {
    /// At most one job a minute, for the minute's first occurrence.
    #[default]
    Minute,
    /// A job for every occurrence, checked every second.
    Second,
}

impl SchedulePrecision {
    /// Every precision.
    pub const ALL: [SchedulePrecision; 2] = [SchedulePrecision::Minute, SchedulePrecision::Second];

    /// The precision as pg-boss stores it.
    pub fn as_str(self) -> &'static str {
        match self {
            SchedulePrecision::Minute => "minute",
            SchedulePrecision::Second => "second",
        }
    }
}

impl FromStr for SchedulePrecision {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|precision| precision.as_str() == value)
            .ok_or(Error::InvalidOption {
                option: "precision",
                rule: "must be minute or second",
            })
    }
}

/// How a schedule is sent: its timezone, key, catch-up policy, precision and the options of its
/// jobs.
#[derive(Debug, Clone, Default)]
pub struct ScheduleOptions {
    pub(crate) timezone: Option<Tz>,
    pub(crate) key: String,
    pub(crate) missed: MissedPolicy,
    pub(crate) precision: SchedulePrecision,
    pub(crate) send: SendOptions,
}

impl ScheduleOptions {
    /// Starts building schedule options.
    pub fn builder() -> ScheduleOptionsBuilder {
        ScheduleOptionsBuilder::default()
    }

    pub(crate) fn timezone_name(&self) -> &str {
        self.timezone.map_or(DEFAULT_TIMEZONE, |timezone| {
            timezone.name()
        })
    }
}

/// Builder for [`ScheduleOptions`].
#[derive(Debug, Clone, Default)]
pub struct ScheduleOptionsBuilder {
    timezone: Option<String>,
    key: Option<String>,
    missed: MissedPolicy,
    precision: SchedulePrecision,
    send: SendOptions,
}

impl ScheduleOptionsBuilder {
    /// IANA timezone the expression is read in, such as `Europe/Madrid`. Defaults to UTC.
    pub fn timezone(mut self, timezone: impl Into<String>) -> Self {
        self.timezone = Some(timezone.into());
        self
    }

    /// Tells apart several schedules on one queue. Defaults to empty.
    pub fn key(mut self, key: impl Into<String>) -> Self {
        self.key = Some(key.into());
        self
    }

    /// What to send for occurrences missed while no pass ran. Defaults to skip.
    pub fn missed(mut self, missed: MissedPolicy) -> Self {
        self.missed = missed;
        self
    }

    /// Whether an expression with a seconds field sends every occurrence or one job a minute.
    /// Defaults to minute.
    pub fn precision(mut self, precision: SchedulePrecision) -> Self {
        self.precision = precision;
        self
    }

    /// Options of the jobs the schedule sends.
    pub fn send_options(mut self, send: SendOptions) -> Self {
        self.send = send;
        self
    }

    /// Validates the options.
    pub fn build(self) -> Result<ScheduleOptions, Error> {
        if !is_object_name(self.key.as_deref().unwrap_or_default()) {
            return Err(Error::InvalidOption {
                option: "key",
                rule: "can only contain alphanumeric characters, underscores, hyphens, periods, or forward slashes",
            });
        }
        // The cron statement files each occurrence once, where send() would try the next slot.
        if self.precision == SchedulePrecision::Second
            && self
                .send
                .throttle
                .is_some_and(|throttle| throttle.next_slot)
        {
            return Err(Error::InvalidOption {
                option: "singleton_next_slot",
                rule: "is not supported with second precision",
            });
        }
        let timezone = self
            .timezone
            .map(|name| name.parse::<Tz>().map_err(|_| Error::InvalidTimezone(name)))
            .transpose()?;
        Ok(ScheduleOptions {
            timezone,
            key: self.key.unwrap_or_default(),
            missed: self.missed,
            precision: self.precision,
            send: self.send,
        })
    }
}

/// A cron schedule that sends a job to its queue at each occurrence.
#[derive(Debug, Clone, PartialEq)]
pub struct Schedule {
    pub(crate) name: QueueName,
    pub(crate) key: String,
    pub(crate) cron: String,
    pub(crate) timezone: String,
    pub(crate) data: Option<Value>,
    pub(crate) options: Option<Value>,
    pub(crate) created_on: DateTime<Utc>,
    pub(crate) updated_on: DateTime<Utc>,
    pub(crate) sent_on: Option<DateTime<Utc>>,
    pub(crate) last_job_id: Option<Uuid>,
    pub(crate) kind: ScheduleKind,
}

impl Schedule {
    /// Queue the schedule sends to.
    pub fn name(&self) -> &QueueName {
        &self.name
    }

    /// Key that tells this schedule apart from others on the queue.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// The expression: cron or a recurrence rule, as [`Schedule::kind`] says.
    pub fn cron(&self) -> &str {
        &self.cron
    }

    /// What the expression is written in.
    pub fn kind(&self) -> ScheduleKind {
        self.kind
    }

    /// Timezone the expression is read in.
    pub fn timezone(&self) -> &str {
        &self.timezone
    }

    /// Payload of each job.
    pub fn data(&self) -> Option<&Value> {
        self.data.as_ref()
    }

    /// Options stored with the schedule.
    pub fn options(&self) -> Option<&Value> {
        self.options.as_ref()
    }

    /// When the schedule was created.
    pub fn created_on(&self) -> DateTime<Utc> {
        self.created_on
    }

    /// When the schedule was last changed.
    pub fn updated_on(&self) -> DateTime<Utc> {
        self.updated_on
    }

    /// Up to when its occurrences have been sent.
    pub fn sent_on(&self) -> Option<DateTime<Utc>> {
        self.sent_on
    }

    /// Id of the last job it sent.
    pub fn last_job_id(&self) -> Option<Uuid> {
        self.last_job_id
    }

    pub(crate) fn missed_policy(&self) -> MissedPolicy {
        self.options
            .as_ref()
            .and_then(|options| options.get("missed"))
            .and_then(Value::as_str)
            .and_then(|missed| missed.parse().ok())
            .unwrap_or_default()
    }

    pub(crate) fn precision(&self) -> SchedulePrecision {
        self.options
            .as_ref()
            .and_then(|options| options.get("precision"))
            .and_then(Value::as_str)
            .and_then(|precision| precision.parse().ok())
            .unwrap_or_default()
    }

    pub(crate) fn parsed_timezone(&self) -> Option<Tz> {
        self.timezone.parse().ok()
    }
}

/// How a schedule reads its expression and what it does about what it has not sent.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Sending {
    pub(crate) timezone: Tz,
    pub(crate) missed: MissedPolicy,
    pub(crate) precision: SchedulePrecision,
}

/// Occurrences a pass sends a job for, given up to when the schedule has sent and the pass's
/// time. After a gap, `once` keeps only the latest occurrence; minute precision keeps one job per
/// minute, for the minute's first occurrence, unless the schedule already sent past it.
pub(crate) fn due_occurrences(
    cron: &Recurrence,
    sending: Sending,
    sent_on: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> Vec<DateTime<Utc>> {
    let Sending {
        timezone,
        missed,
        precision,
    } = sending;
    let window = chrono::Duration::from_std(OCCURRENCE_WINDOW).unwrap_or_default();
    let window_start = now - window;
    let after = sent_on.map_or(window_start, |sent| {
        sent.max(window_start)
    });
    let gap_since = sent_on.filter(|sent| *sent < window_start);
    let missed_one = gap_since
        .filter(|_| missed == MissedPolicy::Once)
        .and_then(|sent| cron.previous(timezone, sent, window_start));
    let all: Vec<DateTime<Utc>> = missed_one
        .into_iter()
        .chain(cron.occurrences(timezone, after, now))
        .collect();
    let sent: Vec<DateTime<Utc>> = match (gap_since, missed) {
        (Some(_), MissedPolicy::Once) => all.last().copied().into_iter().collect(),
        _ => all,
    };
    match precision {
        SchedulePrecision::Second => sent,
        SchedulePrecision::Minute => first_of_each_minute(cron, timezone, sent, sent_on),
    }
}

/// One occurrence per UTC minute: the first the expression has in it, dropped when the schedule
/// already sent through it.
fn first_of_each_minute(
    cron: &Recurrence,
    timezone: Tz,
    occurrences: Vec<DateTime<Utc>>,
    sent_on: Option<DateTime<Utc>>,
) -> Vec<DateTime<Utc>> {
    let minute = chrono::Duration::minutes(1);
    let mut minutes: Vec<DateTime<Utc>> = occurrences
        .iter()
        .filter_map(|occurrence| occurrence.duration_trunc(minute).ok())
        .collect();
    minutes.dedup();
    minutes
        .into_iter()
        .filter_map(|start| {
            cron.occurrences(
                timezone,
                start - chrono::Duration::milliseconds(1),
                start + minute - chrono::Duration::milliseconds(1),
            )
            .into_iter()
            .next()
        })
        .filter(|first| sent_on.is_none_or(|sent| *first > sent))
        .collect()
}

pub(crate) fn schedule_default_timezone() -> &'static str {
    DEFAULT_TIMEZONE
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    #[test]
    fn a_throttle_slot_is_the_start_of_its_minute() {
        let instant = DateTime::parse_from_rfc3339("2026-03-04T05:06:59.900Z")
            .unwrap()
            .to_utc();
        assert_eq!(
            throttle_slot(instant),
            "2026-03-04 05:06:00"
        );
    }

    #[test]
    fn occurrence_keys_escape_the_name() {
        assert_eq!(
            occurrence_key("report", "daily"),
            "report__daily"
        );
        assert_ne!(
            occurrence_key("report_", "daily"),
            occurrence_key("report", "_daily")
        );
        assert_eq!(occurrence_key("a_b", ""), "a\\_b__");
    }

    #[test]
    fn a_refused_job_moves_to_the_next_slot() {
        let job = json!({"data": {"x": 1}, "singletonSeconds": 60});
        let next = next_slot_payload(&job, 30_000).unwrap();
        assert_eq!(next["singletonOffset"], json!(60));
        assert_eq!(
            next["startAfter"],
            json!("31000 milliseconds")
        );
        assert_eq!(next["data"], json!({"x": 1}));
        assert_eq!(
            next_slot_payload(&json!({"data": 1}), 0),
            None
        );
    }

    #[test]
    fn refuses_a_bad_key_and_next_slot_with_seconds() {
        assert!(ScheduleOptions::builder().key("a b").build().is_err());
        assert!(
            ScheduleOptions::builder()
                .key("daily.v2/x-y_z")
                .build()
                .is_ok()
        );
        let next_slot = SendOptions::builder()
            .singleton_next_slot(Duration::from_secs(60))
            .build()
            .unwrap();
        let refused = ScheduleOptions::builder()
            .precision(SchedulePrecision::Second)
            .send_options(next_slot.clone())
            .build();
        assert!(refused.is_err());
        assert!(
            ScheduleOptions::builder()
                .send_options(next_slot)
                .build()
                .is_ok()
        );
    }

    fn utc(missed: MissedPolicy) -> Sending {
        Sending {
            timezone: Tz::UTC,
            missed,
            precision: SchedulePrecision::Minute,
        }
    }

    fn at(hour: u32, minute: u32, second: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 3, 2, hour, minute, second)
            .unwrap()
    }

    #[test]
    fn rejects_garbage_and_blank_expressions() {
        assert!(matches!(
            CronExpression::try_from("nope"),
            Err(Error::InvalidCron(_))
        ));
        assert!(matches!(
            CronExpression::try_from(" "),
            Err(Error::InvalidCron(_))
        ));
        assert!(CronExpression::try_from("*/5 * * * *").is_ok());
        assert!(CronExpression::try_from("*/10 * * * * *").is_ok());
    }

    #[test]
    fn rejects_unknown_timezones() {
        let result = ScheduleOptions::builder().timezone("Mars/Olympus").build();
        assert!(matches!(
            result,
            Err(Error::InvalidTimezone(_))
        ));
    }

    #[test]
    fn sends_the_occurrence_in_the_window() {
        let every_minute = Recurrence::Cron(Box::new(
            CronExpression::try_from("* * * * *").unwrap(),
        ));
        let due = due_occurrences(
            &every_minute,
            utc(MissedPolicy::Skip),
            Some(at(10, 0, 30)),
            at(10, 1, 10),
        );
        assert_eq!(due, vec![at(10, 1, 0)]);
    }

    #[test]
    fn sends_nothing_already_sent() {
        let every_minute = Recurrence::Cron(Box::new(
            CronExpression::try_from("* * * * *").unwrap(),
        ));
        let due = due_occurrences(
            &every_minute,
            utc(MissedPolicy::Skip),
            Some(at(10, 1, 0)),
            at(10, 1, 40),
        );
        assert!(due.is_empty());
    }

    #[test]
    fn skip_ignores_a_gap_and_once_sends_its_latest_occurrence() {
        let hourly = Recurrence::Cron(Box::new(
            CronExpression::try_from("0 * * * *").unwrap(),
        ));
        let skipped = due_occurrences(
            &hourly,
            utc(MissedPolicy::Skip),
            Some(at(6, 0, 0)),
            at(9, 30, 0),
        );
        assert!(skipped.is_empty());
        let caught_up = due_occurrences(
            &hourly,
            utc(MissedPolicy::Once),
            Some(at(6, 0, 0)),
            at(9, 30, 0),
        );
        assert_eq!(caught_up, vec![at(9, 0, 0)]);
    }

    #[test]
    fn once_sends_a_single_job_for_a_gap_and_the_due_window() {
        let every_minute = Recurrence::Cron(Box::new(
            CronExpression::try_from("* * * * *").unwrap(),
        ));
        let due = due_occurrences(
            &every_minute,
            utc(MissedPolicy::Once),
            Some(at(6, 0, 0)),
            at(9, 30, 10),
        );
        assert_eq!(due, vec![at(9, 30, 0)]);
    }

    #[test]
    fn minute_precision_sends_one_job_a_minute() {
        let every_ten_seconds = Recurrence::Cron(Box::new(
            CronExpression::try_from("*/10 * * * * *").unwrap(),
        ));
        let due = due_occurrences(
            &every_ten_seconds,
            utc(MissedPolicy::Skip),
            Some(at(10, 0, 30)),
            at(10, 1, 25),
        );
        assert_eq!(due, vec![at(10, 1, 0)]);
        let again = due_occurrences(
            &every_ten_seconds,
            utc(MissedPolicy::Skip),
            Some(at(10, 1, 25)),
            at(10, 1, 55),
        );
        assert!(again.is_empty());
    }

    #[test]
    fn second_precision_sends_every_occurrence() {
        let every_ten_seconds = Recurrence::Cron(Box::new(
            CronExpression::try_from("*/10 * * * * *").unwrap(),
        ));
        let sending = Sending {
            timezone: Tz::UTC,
            missed: MissedPolicy::Skip,
            precision: SchedulePrecision::Second,
        };
        let due = due_occurrences(
            &every_ten_seconds,
            sending,
            Some(at(10, 0, 55)),
            at(10, 1, 25),
        );
        assert_eq!(
            due,
            vec![at(10, 1, 0), at(10, 1, 10), at(10, 1, 20)]
        );
    }

    #[test]
    fn previews_the_next_occurrences() {
        let hourly = Recurrence::Cron(Box::new(
            CronExpression::try_from("0 * * * *").unwrap(),
        ));
        assert_eq!(
            hourly.upcoming(Tz::UTC, at(9, 0, 0), 2),
            vec![at(10, 0, 0), at(11, 0, 0)]
        );
    }

    #[test]
    fn reads_the_expression_in_its_timezone() {
        let nine_am = Recurrence::Cron(Box::new(
            CronExpression::try_from("0 9 * * *").unwrap(),
        ));
        let madrid: Tz = "Europe/Madrid".parse().unwrap();
        let due = due_occurrences(
            &nine_am,
            Sending {
                timezone: madrid,
                missed: MissedPolicy::Skip,
                precision: SchedulePrecision::Minute,
            },
            None,
            at(8, 0, 30),
        );
        assert_eq!(due, vec![at(8, 0, 0)]);
    }
}

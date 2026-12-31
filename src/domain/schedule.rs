use std::{str::FromStr, time::Duration};

use serde_json::{Value, json};

use super::engines::CronEngine;
use super::{
    JobId, QueueName, Recurrence, RecurrenceRule, SendOptions, TimeZone, Timestamp,
    queue_name::is_object_name, recurrence::is_rule,
};
use crate::Error;

/// Timezone schedules use when none is given.
pub(crate) const DEFAULT_TIMEZONE: &str = "UTC";
const MINUTE: Duration = Duration::from_secs(60);
const MILLISECOND: Duration = Duration::from_millis(1);
/// How far back a cron pass looks for occurrences it has not sent.
pub(crate) const OCCURRENCE_WINDOW: Duration = Duration::from_secs(60);

/// The queue releases before 12.40 file schedule occurrences on. Kept, without a worker, so the
/// cron pass can file completed bridge rows there and drain what older instances queue.
pub(crate) const SEND_IT_QUEUE: &str = "__pgboss__send-it";

/// The throttle slot an instant falls in, as the UTC wall time `singleton_on` holds: the start
/// of its [`OCCURRENCE_WINDOW`].
pub(crate) fn throttle_slot(instant: Timestamp) -> String {
    instant.truncated(OCCURRENCE_WINDOW).to_utc_wall_seconds()
}

/// The singleton key an occurrence is filed under on [`SEND_IT_QUEUE`]. The name's underscores
/// are escaped, so the first unescaped `__` is the separator and no two (name, key) pairs share
/// a key; names without underscores keep the key older releases wrote.
pub(crate) fn occurrence_key(name: &str, key: &str) -> String {
    format!("{}__{key}", name.replace('_', "\\_"))
}

/// The payload of a scheduled job a throttle slot refused, sent again for the next slot the way
/// `send` does with a debounce: it starts then, offset into that slot. `None` for a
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
    cron: CronEngine,
}

impl CronExpression {
    /// The expression as written.
    pub fn as_str(&self) -> &str {
        &self.text
    }
}

impl Recurrence for CronExpression {
    fn occurrences(
        &self,
        timezone: TimeZone,
        after: Timestamp,
        until: Timestamp,
    ) -> Vec<Timestamp> {
        self.cron.occurrences(timezone, after, until)
    }

    fn previous(
        &self,
        timezone: TimeZone,
        since: Timestamp,
        before: Timestamp,
    ) -> Option<Timestamp> {
        self.cron.previous(timezone, since, before)
    }

    fn upcoming(&self, timezone: TimeZone, from: Timestamp, count: usize) -> Vec<Timestamp> {
        self.cron.upcoming(timezone, from, count)
    }
}

/// What a schedule's expression is written in.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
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
pub(crate) enum ScheduleExpression {
    Cron(Box<CronExpression>),
    Rule(RecurrenceRule),
}

impl ScheduleExpression {
    /// Reads `expression` as a recurrence rule when it looks like one, otherwise as cron.
    pub(crate) fn parse(expression: &str, timezone: TimeZone) -> Result<Self, Error> {
        let kind = if is_rule(expression) {
            ScheduleKind::Rrule
        } else {
            ScheduleKind::Cron
        };
        Self::stored(kind, expression, timezone)
    }

    /// Reads a stored expression by its stored kind.
    pub(crate) fn stored(
        kind: ScheduleKind,
        expression: &str,
        timezone: TimeZone,
    ) -> Result<Self, Error> {
        match kind {
            ScheduleKind::Rrule => {
                RecurrenceRule::parse(expression, timezone).map(ScheduleExpression::Rule)
            }
            ScheduleKind::Cron => CronExpression::try_from(expression)
                .map(|cron| ScheduleExpression::Cron(Box::new(cron))),
        }
    }

    pub(crate) fn as_str(&self) -> &str {
        match self {
            ScheduleExpression::Cron(cron) => cron.as_str(),
            ScheduleExpression::Rule(rule) => rule.as_str(),
        }
    }

    pub(crate) fn kind(&self) -> ScheduleKind {
        match self {
            ScheduleExpression::Cron(_) => ScheduleKind::Cron,
            ScheduleExpression::Rule(_) => ScheduleKind::Rrule,
        }
    }

    fn recurrence(&self) -> &dyn Recurrence {
        match self {
            ScheduleExpression::Cron(cron) => cron.as_ref(),
            ScheduleExpression::Rule(rule) => rule,
        }
    }
}

impl Recurrence for ScheduleExpression {
    fn occurrences(
        &self,
        timezone: TimeZone,
        after: Timestamp,
        until: Timestamp,
    ) -> Vec<Timestamp> {
        self.recurrence().occurrences(timezone, after, until)
    }

    fn previous(
        &self,
        timezone: TimeZone,
        since: Timestamp,
        before: Timestamp,
    ) -> Option<Timestamp> {
        self.recurrence().previous(timezone, since, before)
    }

    fn upcoming(&self, timezone: TimeZone, from: Timestamp, count: usize) -> Vec<Timestamp> {
        self.recurrence().upcoming(timezone, from, count)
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
        value.parse()
    }
}

impl FromStr for CronExpression {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let text = value.trim();
        Some(text)
            .filter(|text| !text.is_empty())
            .and_then(CronEngine::parse)
            .map(|cron| Self {
                text: text.to_string(),
                cron,
            })
            .ok_or_else(|| Error::InvalidCron(value.to_string()))
    }
}

/// What to send for occurrences that fell in a gap between cron passes, such as downtime.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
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
#[non_exhaustive]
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

/// How a schedule is sent: the payload, timezone, key, catch-up policy and precision, and the
/// options of its jobs.
#[derive(Debug, Clone, Default)]
pub struct ScheduleOptions {
    pub(crate) data: Option<Value>,
    pub(crate) timezone: Option<TimeZone>,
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
    data: Option<Value>,
    timezone: Option<TimeZone>,
    key: Option<String>,
    missed: MissedPolicy,
    precision: SchedulePrecision,
    send: SendOptions,
}

impl ScheduleOptionsBuilder {
    /// Payload of every job the schedule sends. Defaults to none.
    pub fn data(mut self, data: impl Into<crate::Payload>) -> Self {
        self.data = Some(data.into());
        self
    }

    /// Timezone the expression is read in, such as `"Europe/Madrid".parse()?`. Defaults to UTC.
    pub fn timezone(mut self, timezone: TimeZone) -> Self {
        self.timezone = Some(timezone);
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
                option: "debounce",
                rule: "is not supported with second precision",
            });
        }
        Ok(ScheduleOptions {
            data: self.data,
            timezone: self.timezone,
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
    pub(crate) created_on: Timestamp,
    pub(crate) updated_on: Timestamp,
    pub(crate) sent_on: Option<Timestamp>,
    pub(crate) last_job_id: Option<JobId>,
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
    pub fn created_on(&self) -> Timestamp {
        self.created_on
    }

    /// When the schedule was last changed.
    pub fn updated_on(&self) -> Timestamp {
        self.updated_on
    }

    /// Up to when its occurrences have been sent.
    pub fn sent_on(&self) -> Option<Timestamp> {
        self.sent_on
    }

    /// Id of the last job it sent.
    pub fn last_job_id(&self) -> Option<JobId> {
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

    pub(crate) fn parsed_timezone(&self) -> Option<TimeZone> {
        self.timezone.parse().ok()
    }
}

/// How a schedule reads its expression and what it does about what it has not sent.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Sending {
    pub(crate) timezone: TimeZone,
    pub(crate) missed: MissedPolicy,
    pub(crate) precision: SchedulePrecision,
}

/// Occurrences a pass sends a job for, given up to when the schedule has sent and the pass's
/// time. After a gap, `once` keeps only the latest occurrence; minute precision keeps one job per
/// minute, for the minute's first occurrence, unless the schedule already sent past it.
pub(crate) fn due_occurrences(
    cron: &impl Recurrence,
    sending: Sending,
    sent_on: Option<Timestamp>,
    now: Timestamp,
) -> Vec<Timestamp> {
    let Sending {
        timezone,
        missed,
        precision,
    } = sending;
    let window_start = now.saturating_sub(OCCURRENCE_WINDOW);
    let after = sent_on.map_or(window_start, |sent| {
        sent.max(window_start)
    });
    let gap_since = sent_on.filter(|sent| *sent < window_start);
    let missed_one = gap_since
        .filter(|_| missed == MissedPolicy::Once)
        .and_then(|sent| cron.previous(timezone, sent, window_start));
    let all: Vec<Timestamp> = missed_one
        .into_iter()
        .chain(cron.occurrences(timezone, after, now))
        .collect();
    let sent: Vec<Timestamp> = match (gap_since, missed) {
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
    cron: &impl Recurrence,
    timezone: TimeZone,
    occurrences: Vec<Timestamp>,
    sent_on: Option<Timestamp>,
) -> Vec<Timestamp> {
    let mut minutes: Vec<Timestamp> = occurrences
        .iter()
        .map(|occurrence| occurrence.truncated(MINUTE))
        .collect();
    minutes.dedup();
    minutes
        .into_iter()
        .filter_map(|start| {
            cron.occurrences(
                timezone,
                start.saturating_sub(MILLISECOND),
                start.saturating_add(MINUTE).saturating_sub(MILLISECOND),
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
    use super::*;

    #[test]
    fn parses_a_cron_expression_from_a_str() {
        assert_eq!(
            "0 * * * *".parse::<CronExpression>().unwrap().as_str(),
            "0 * * * *"
        );
        assert!(matches!(
            "not cron".parse::<CronExpression>(),
            Err(Error::InvalidCron(_))
        ));
    }

    #[test]
    fn schedule_options_carry_the_data_of_the_jobs_they_send() {
        let options = ScheduleOptions::builder()
            .data(serde_json::json!({"report": "daily"}))
            .build()
            .unwrap();
        assert_eq!(
            options.data,
            Some(serde_json::json!({"report": "daily"}))
        );
        assert_eq!(ScheduleOptions::default().data, None);
    }

    #[test]
    fn a_throttle_slot_is_the_start_of_its_minute() {
        let instant: Timestamp = "2026-03-04T05:06:59.900Z".parse().unwrap();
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
            .debounce(Duration::from_secs(60))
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
            timezone: TimeZone::UTC,
            missed,
            precision: SchedulePrecision::Minute,
        }
    }

    fn at(hour: u32, minute: u32, second: u32) -> Timestamp {
        format!("2026-03-02T{hour:02}:{minute:02}:{second:02}Z")
            .parse()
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
        assert!(matches!(
            "Mars/Olympus".parse::<TimeZone>(),
            Err(Error::InvalidTimezone(_))
        ));
    }

    #[test]
    fn sends_the_occurrence_in_the_window() {
        let every_minute = ScheduleExpression::Cron(Box::new(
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
        let every_minute = ScheduleExpression::Cron(Box::new(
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
        let hourly = ScheduleExpression::Cron(Box::new(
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
        let every_minute = ScheduleExpression::Cron(Box::new(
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
        let every_ten_seconds = ScheduleExpression::Cron(Box::new(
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
        let every_ten_seconds = ScheduleExpression::Cron(Box::new(
            CronExpression::try_from("*/10 * * * * *").unwrap(),
        ));
        let sending = Sending {
            timezone: TimeZone::UTC,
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
        let hourly = ScheduleExpression::Cron(Box::new(
            CronExpression::try_from("0 * * * *").unwrap(),
        ));
        assert_eq!(
            hourly.upcoming(TimeZone::UTC, at(9, 0, 0), 2),
            vec![at(10, 0, 0), at(11, 0, 0)]
        );
    }

    #[test]
    fn reads_the_expression_in_its_timezone() {
        let nine_am = ScheduleExpression::Cron(Box::new(
            CronExpression::try_from("0 9 * * *").unwrap(),
        ));
        let madrid: TimeZone = "Europe/Madrid".parse().unwrap();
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

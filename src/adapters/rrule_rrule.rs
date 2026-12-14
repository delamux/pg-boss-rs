//! The recurrence-rule adapter on `rrule`: evaluates RFC 5545 rules (RRULE with optional
//! DTSTART, RDATE and EXDATE lines) in a timezone.

use chrono::{DateTime, Datelike, Months, NaiveDateTime, Utc};
use rrule::{Frequency, RRuleSet};

use super::time;
use crate::domain::{Recurrence, TimeZone, Timestamp};

/// Where a rule with no DTSTART of its own recurs from: midnight of 1970-01-01 in the schedule's
/// timezone, the same in every process, so INTERVAL keeps its phase across restarts.
const EPOCH_DTSTART: &str = "19700101T000000";
const ICAL_FORMAT: &str = "%Y%m%dT%H%M%S";

/// A rule's lines, ready to evaluate in any timezone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RruleSchedule {
    dtstart: Option<String>,
    lines: Vec<String>,
}

impl RruleSchedule {
    /// The rule of a DTSTART line, if it has one, and its RRULE, RDATE and EXDATE lines;
    /// the reason the library refuses them when read in `timezone`.
    pub(crate) fn new(
        dtstart: Option<String>,
        lines: Vec<String>,
        timezone: TimeZone,
    ) -> Result<Self, String> {
        let rule = Self { dtstart, lines };
        rule.set(timezone, None)
            .map(|_| rule)
            .map_err(|error| error.to_string())
    }

    /// The DTSTART line: the rule's own, with a floating one placed in `timezone`, or the epoch.
    fn dtstart_line(&self, timezone: TimeZone) -> String {
        match &self.dtstart {
            None => format!(
                "DTSTART;TZID={}:{EPOCH_DTSTART}",
                timezone.name()
            ),
            Some(line) if line.contains("TZID=") || line.ends_with('Z') || line.ends_with('z') => {
                line.clone()
            }
            Some(line) => {
                let value = line.split_once(':').map_or("", |(_, value)| value);
                format!(
                    "DTSTART;TZID={}:{value}",
                    timezone.name()
                )
            }
        }
    }

    /// The rule as a set, its DTSTART moved forward by whole periods to just before `near` when
    /// that cannot change which occurrences it has.
    fn set(
        &self,
        timezone: TimeZone,
        near: Option<Timestamp>,
    ) -> Result<RRuleSet, rrule::RRuleError> {
        let build =
            |dtstart: &str| format!("{dtstart}\n{}", self.lines.join("\n")).parse::<RRuleSet>();
        let set = build(&self.dtstart_line(timezone))?;
        match near.and_then(|near| reanchored(&set, time::to_chrono(near))) {
            Some(moved) => build(&moved),
            None => Ok(set),
        }
    }

    /// Occurrences after `after`, in order, while `keep` holds, at most `limit`.
    fn after(
        &self,
        timezone: TimeZone,
        after: Timestamp,
        limit: usize,
        keep: impl Fn(&Timestamp) -> bool,
    ) -> Vec<Timestamp> {
        self.set(timezone, Some(after))
            .map(|set| {
                (&set)
                    .into_iter()
                    .map_while(|occurrence| time::from_chrono(&occurrence))
                    .skip_while(|occurrence| *occurrence <= after)
                    .take_while(keep)
                    .take(limit)
                    .collect()
            })
            .unwrap_or_default()
    }
}

impl Recurrence for RruleSchedule {
    fn occurrences(
        &self,
        timezone: TimeZone,
        after: Timestamp,
        until: Timestamp,
    ) -> Vec<Timestamp> {
        self.after(
            timezone,
            after,
            usize::MAX,
            |occurrence| *occurrence <= until,
        )
    }

    fn previous(
        &self,
        timezone: TimeZone,
        since: Timestamp,
        before: Timestamp,
    ) -> Option<Timestamp> {
        self.occurrences(timezone, since, before).last().copied()
    }

    fn upcoming(&self, timezone: TimeZone, from: Timestamp, count: usize) -> Vec<Timestamp> {
        self.after(timezone, from, count, |_| true)
    }
}

/// A DTSTART line whole periods later than the set's, at or before `near`, keeping the rule's
/// phase. None when moving it could change the occurrences: a COUNT counts from DTSTART, several
/// rules have no common period, and a month or year step can clamp a day past the 28th.
fn reanchored(set: &RRuleSet, near: DateTime<Utc>) -> Option<String> {
    let [rule] = set.get_rrule().as_slice() else {
        return None;
    };
    if rule.get_count().is_some() {
        return None;
    }
    let start = set.get_dt_start();
    let timezone = start.timezone();
    let local_start = start.naive_local();
    let local_near = near.with_timezone(&timezone).naive_local();
    if local_near <= local_start {
        return None;
    }
    let interval = i64::from(rule.get_interval().max(1));
    let fixed = |unit_seconds: i64| {
        let period = interval * unit_seconds;
        let periods = (local_near - local_start).num_seconds() / period;
        local_start.checked_add_signed(chrono::Duration::seconds(
            periods.saturating_sub(1).max(0) * period,
        ))
    };
    let calendar = |months_per_step: i64| {
        let step = interval * months_per_step;
        let months = i64::from(local_near.year() - local_start.year()) * 12
            + i64::from(local_near.month())
            - i64::from(local_start.month());
        let steps = (months / step).saturating_sub(1).max(0);
        (local_start.day() <= 28)
            .then(|| u32::try_from(steps * step).ok())
            .flatten()
            .and_then(|months| local_start.checked_add_months(Months::new(months)))
    };
    let moved: Option<NaiveDateTime> = match rule.get_freq() {
        Frequency::Secondly => fixed(1),
        Frequency::Minutely => fixed(60),
        Frequency::Hourly => fixed(3600),
        Frequency::Daily => fixed(86_400),
        Frequency::Weekly => fixed(7 * 86_400),
        Frequency::Monthly => calendar(1),
        Frequency::Yearly => calendar(12),
    };
    moved.filter(|moved| *moved > local_start).map(|moved| {
        format!(
            "DTSTART;TZID={}:{}",
            timezone.name(),
            moved.format(ICAL_FORMAT)
        )
    })
}

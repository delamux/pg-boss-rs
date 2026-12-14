//! The recurrence-rule adapter on `rrule`: evaluates RFC 5545 rules (RRULE with optional
//! DTSTART, RDATE and EXDATE lines) in a timezone.
//!
//! rrule works on chrono and chrono-tz values. This adapter never names chrono: it hands rrule
//! text, reads back each occurrence's microseconds since the epoch, and does its own calendar
//! arithmetic on jiff.

use std::time::Duration;

use jiff::{SignedDuration, ToSpan, civil};
use rrule::{Frequency, RRuleSet};

use super::time;
use crate::domain::{Recurrence, TimeZone, Timestamp};

/// Where a rule with no DTSTART of its own recurs from: midnight of 1970-01-01 in the schedule's
/// timezone, the same in every process, so INTERVAL keeps its phase across restarts.
const EPOCH_DTSTART: &str = "19700101T000000";
const ICAL_FORMAT: &str = "%Y%m%dT%H%M%S";
const FIRST_LOOKBACK: Duration = Duration::from_secs(60 * 60);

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
        match near.and_then(|near| reanchored(&set, near)) {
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
                    .map_while(|occurrence| {
                        Timestamp::from_unix_micros(occurrence.timestamp_micros())
                    })
                    .skip_while(|occurrence| *occurrence <= after)
                    .filter(not_repeated())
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
        lookback_starts(since, before)
            .find_map(|start| self.occurrences(timezone, start, before).last().copied())
    }

    fn upcoming(&self, timezone: TimeZone, from: Timestamp, count: usize) -> Vec<Timestamp> {
        self.after(timezone, from, count, |_| true)
    }
}

/// Where to start looking for the occurrence before `before`: windows that double back from it
/// until they reach `since`, so a frequent rule is not walked over its whole past.
fn lookback_starts(since: Timestamp, before: Timestamp) -> impl Iterator<Item = Timestamp> {
    std::iter::successors(Some(FIRST_LOOKBACK), |span| {
        span.checked_mul(2)
    })
    .map(move |span| before.saturating_sub(span).max(since))
    .scan(false, move |reached_since, start| {
        (!*reached_since).then(|| {
            *reached_since = start == since;
            start
        })
    })
}

/// rrule yields the end of a spring-forward gap twice for sub-daily rules, once for the wall time
/// lost in the gap and once for its own; occurrences come in order, so a repeat is a neighbour.
fn not_repeated() -> impl FnMut(&Timestamp) -> bool {
    let mut last = None;
    move |occurrence| last.replace(*occurrence) != Some(*occurrence)
}

/// A DTSTART line whole periods later than the set's, at or before `near`, keeping the rule's
/// phase. None when moving it could change the occurrences: a COUNT counts from DTSTART, several
/// rules have no common period, and a month or year step can clamp a day past the 28th.
fn reanchored(set: &RRuleSet, near: Timestamp) -> Option<String> {
    let [rule] = set.get_rrule().as_slice() else {
        return None;
    };
    if rule.get_count().is_some() {
        return None;
    }
    let start = set.get_dt_start();
    let zone = start.timezone();
    let local_start = wall_time(start.naive_local().and_utc().timestamp_micros())?;
    let local_near = time::to_jiff(near)
        .to_zoned_datetime(time::zone_rules(zone.name())?)
        .datetime();
    if local_near <= local_start {
        return None;
    }
    let interval = i64::from(rule.get_interval().max(1));
    let fixed = |unit_seconds: i64| {
        let period = interval * unit_seconds;
        let periods = local_near.duration_since(local_start).as_secs() / period;
        local_start
            .checked_add(SignedDuration::from_secs(
                periods.saturating_sub(1).max(0) * period,
            ))
            .ok()
    };
    let calendar = |months_per_step: i64| {
        let step = interval * months_per_step;
        let months = i64::from(local_near.year() - local_start.year()) * 12
            + i64::from(local_near.month())
            - i64::from(local_start.month());
        let steps = (months / step).saturating_sub(1).max(0);
        (local_start.day() <= 28)
            .then(|| local_start.checked_add((steps * step).months()).ok())
            .flatten()
    };
    let moved = match rule.get_freq() {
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
            zone.name(),
            moved.strftime(ICAL_FORMAT)
        )
    })
}

/// The wall time that `micros`, read as UTC, shows.
fn wall_time(micros: i64) -> Option<civil::DateTime> {
    jiff::Timestamp::from_microsecond(micros)
        .ok()
        .map(|instant| {
            instant
                .to_zoned_datetime(jiff::tz::TimeZone::UTC)
                .datetime()
        })
}

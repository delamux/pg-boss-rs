//! The recurrence-rule adapter on `rrule`: evaluates RFC 5545 rules (RRULE with optional
//! DTSTART, RDATE and EXDATE lines) in a timezone.
//!
//! rrule works on chrono and chrono-tz values. This adapter never names chrono: it hands rrule
//! text, reads back each occurrence's microseconds since the epoch, and does its own calendar
//! arithmetic on jiff.

use std::{collections::VecDeque, time::Duration};

use jiff::{SignedDuration, ToSpan, civil, tz::AmbiguousOffset};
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
                let occurrences = (&set).into_iter().map_while(|occurrence| {
                    Timestamp::from_unix_micros(occurrence.timestamp_micros())
                });
                with_second_passes(occurrences, SecondPass::of(&set))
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

// How a rule that steps by the hour or less, without pinning its hours, runs through a fall-back
// overlap: rrule walks wall-clock time and reads a repeated wall time once, at its first pass,
// while a job queue's "every hour" means every real hour, as cron does.
struct SecondPass {
    zone: jiff::tz::TimeZone,
    single: Vec<Timestamp>,
    excluded: Vec<Timestamp>,
}

impl SecondPass {
    fn of(set: &RRuleSet) -> Option<Self> {
        let [rule] = set.get_rrule().as_slice() else {
            return None;
        };
        let sub_daily = matches!(
            rule.get_freq(),
            Frequency::Hourly | Frequency::Minutely | Frequency::Secondly
        );
        if !sub_daily || !rule.get_by_hour().is_empty() {
            return None;
        }
        Some(Self {
            zone: time::zone_rules(set.get_dt_start().timezone().name())?,
            single: instants(set.get_rdate().iter().map(|date| date.timestamp_micros())),
            excluded: instants(set.get_exdate().iter().map(|date| date.timestamp_micros())),
        })
    }

    // An RDATE is one instant, not a step of the rule, so it gets no second pass; an EXDATE can
    // name the second pass on its own.
    fn of_occurrence(&self, occurrence: Timestamp) -> Option<Timestamp> {
        if self.single.contains(&occurrence) {
            return None;
        }
        let instant = time::to_jiff(occurrence);
        let wall = self.zone.to_datetime(instant);
        let AmbiguousOffset::Fold { after, .. } = self.zone.to_ambiguous_timestamp(wall).offset()
        else {
            return None;
        };
        after
            .to_timestamp(wall)
            .ok()
            .filter(|later| *later > instant)
            .and_then(time::from_jiff)
            .filter(|later| !self.excluded.contains(later))
    }
}

fn instants(micros: impl Iterator<Item = i64>) -> Vec<Timestamp> {
    micros.filter_map(Timestamp::from_unix_micros).collect()
}

// The occurrences with the second pass of each one a fall-back overlap repeats, merged in order:
// a second pass comes an overlap later than its first, after the first passes that follow it.
fn with_second_passes(
    occurrences: impl Iterator<Item = Timestamp>,
    second_pass: Option<SecondPass>,
) -> impl Iterator<Item = Timestamp> {
    let mut occurrences = occurrences.peekable();
    let mut pending = VecDeque::new();
    std::iter::from_fn(move || {
        let pending_first = pending.front().is_some_and(|repeat| {
            occurrences
                .peek()
                .is_none_or(|next: &Timestamp| repeat < next)
        });
        if pending_first {
            return pending.pop_front();
        }
        let occurrence = occurrences.next()?;
        pending.extend(
            second_pass
                .as_ref()
                .and_then(|pass| pass.of_occurrence(occurrence)),
        );
        Some(occurrence)
    })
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
    let rules = time::zone_rules(zone.name())?;
    let local_start = wall_time(start.naive_local().and_utc().timestamp_micros())?;
    let local_near = rules.to_datetime(time::to_jiff(near));
    if local_near <= local_start {
        return None;
    }
    let step = Step::of(rule);
    // rrule refuses a DTSTART whose wall time a DST transition skips or repeats, so the anchor
    // steps back whole periods until it lands on a wall time that happens exactly once.
    (1..step.periods_between(local_start, local_near))
        .rev()
        .map_while(|periods| step.after(local_start, periods))
        .find(|moved| !rules.to_ambiguous_timestamp(*moved).is_ambiguous())
        .map(|moved| {
            format!(
                "DTSTART;TZID={}:{}",
                zone.name(),
                moved.strftime(ICAL_FORMAT)
            )
        })
}

// A rule's period: a fixed number of seconds, or a number of months.
enum Step {
    Seconds(i64),
    Months(i64),
}

impl Step {
    fn of(rule: &rrule::RRule) -> Self {
        let interval = i64::from(rule.get_interval().max(1));
        match rule.get_freq() {
            Frequency::Secondly => Self::Seconds(interval),
            Frequency::Minutely => Self::Seconds(interval * 60),
            Frequency::Hourly => Self::Seconds(interval * 3600),
            Frequency::Daily => Self::Seconds(interval * 86_400),
            Frequency::Weekly => Self::Seconds(interval * 7 * 86_400),
            Frequency::Monthly => Self::Months(interval),
            Frequency::Yearly => Self::Months(interval * 12),
        }
    }

    fn periods_between(&self, start: civil::DateTime, end: civil::DateTime) -> i64 {
        match self {
            Self::Seconds(seconds) => end.duration_since(start).as_secs() / seconds,
            Self::Months(months) => {
                (i64::from(end.year() - start.year()) * 12 + i64::from(end.month())
                    - i64::from(start.month()))
                    / months
            }
        }
    }

    fn after(&self, start: civil::DateTime, periods: i64) -> Option<civil::DateTime> {
        match self {
            Self::Seconds(seconds) => start
                .checked_add(SignedDuration::from_secs(
                    periods * seconds,
                ))
                .ok(),
            Self::Months(months) => (start.day() <= 28)
                .then(|| start.checked_add((periods * months).months()).ok())
                .flatten(),
        }
    }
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

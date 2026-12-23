//! The recurrence-rule adapter on `rrule`: evaluates RFC 5545 rules (RRULE with optional
//! DTSTART, RDATE and EXDATE lines) in a timezone.
//!
//! rrule works on chrono and chrono-tz values. This adapter never names chrono: it hands rrule
//! text, reads back each occurrence's microseconds since the epoch, and does its own calendar
//! arithmetic on jiff.
//!
//! rrule walks wall-clock time, which is not what a job queue wants around DST, so it is only
//! asked for wall times in UTC, where none is skipped or repeated, and this adapter places them in
//! the rule's timezone. A rule stepping by the day or more keeps its wall time and drops one a
//! spring-forward gap skips, as RFC 5545 requires. A rule stepping by the hour or less steps in
//! real time, one UTC-offset period at a time, so "every 2 hours" is two real hours on both sides
//! of a transition. Both match pg-boss.

use std::time::Duration;

use jiff::{
    SignedDuration, ToSpan, civil,
    tz::{AmbiguousOffset, Offset},
};
use rrule::{Frequency, RRuleSet};

use super::time;
use crate::domain::{Recurrence, TimeZone, Timestamp};

mod skip;

/// Where a rule with no DTSTART of its own recurs from: midnight of 1970-01-01 in the schedule's
/// timezone, the same in every process, so INTERVAL keeps its phase across restarts.
const EPOCH_DTSTART: &str = "19700101T000000";
const ICAL_FORMAT: &str = "%Y%m%dT%H%M%S";
const FIRST_LOOKBACK: Duration = Duration::from_secs(60 * 60);
const RRULE: &str = "RRULE";
const BYHOUR: &str = "BYHOUR";
const BYMINUTE: &str = "BYMINUTE";
// Applied by this adapter rather than rrule, which would count and stop in the wrong time.
const LIMITS: [&str; 2] = ["COUNT", "UNTIL"];
// How far a later offset period's first occurrence can come before the one the period before
// pointed at: a phase shift by the change of offset, never more than a day.
const PHASE_MARGIN: SignedDuration = SignedDuration::from_hours(24);
const SECONDS_IN_A_DAY: i64 = 86_400;
// Longer than any gap date filters leave between the days a rule runs, a skipped leap day included.
const REFUSAL_HORIZON: SignedDuration = SignedDuration::from_hours(9 * 366 * 24);

type Occurrences = Box<dyn Iterator<Item = Timestamp>>;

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
        rule.compile(timezone).map(|_| rule)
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

    fn compile(&self, timezone: TimeZone) -> Result<Compiled, String> {
        let dtstart = self.dtstart_line(timezone);
        // rrule reads no RFC 7529 part; Rule::of reads each RRULE again with them.
        let readable: Vec<String> = self
            .lines
            .iter()
            .map(|line| {
                if is_rrule(line) {
                    without(line, &skip::CALENDAR_PARTS)
                } else {
                    line.clone()
                }
            })
            .collect();
        let set = format!("{dtstart}\n{}", readable.join("\n"))
            .parse::<RRuleSet>()
            .map_err(|error| error.to_string())?;
        let start = set.get_dt_start();
        let zone_name = start.timezone().name().to_string();
        let zone =
            time::zone_rules(&zone_name).ok_or_else(|| format!("unknown timezone {zone_name}"))?;
        let anchor = Anchor {
            instant: instant_of(start.timestamp_micros())?,
            wall: wall_time(start.naive_local().and_utc().timestamp_micros())
                .ok_or_else(|| "DTSTART is out of range".to_string())?,
        };
        let rules = self
            .lines
            .iter()
            .filter(|line| is_rrule(line))
            .map(|line| Rule::of(&dtstart, line, anchor))
            .collect::<Result<Vec<_>, _>>()?;
        let mut included = instants(set.get_rdate().iter().map(|date| date.timestamp_micros()));
        included.sort();
        Ok(Compiled {
            zone,
            rules,
            included,
            excluded: instants(set.get_exdate().iter().map(|date| date.timestamp_micros())),
        })
    }

    /// Occurrences after `after`, in order, while `keep` holds, at most `limit`.
    fn after(
        &self,
        timezone: TimeZone,
        after: Timestamp,
        limit: usize,
        keep: impl Fn(&Timestamp) -> bool,
    ) -> Vec<Timestamp> {
        self.compile(timezone)
            .map(|compiled| compiled.after(after).take_while(keep).take(limit).collect())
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

// A rule read in its timezone: each RRULE on its own, since each counts and ends on its own, and
// the RDATE and EXDATE instants.
struct Compiled {
    zone: jiff::tz::TimeZone,
    rules: Vec<Rule>,
    included: Vec<Timestamp>,
    excluded: Vec<Timestamp>,
}

impl Compiled {
    fn after(self, after: Timestamp) -> impl Iterator<Item = Timestamp> {
        let Self {
            zone,
            rules,
            included,
            excluded,
        } = self;
        let sources = rules
            .into_iter()
            .map(|rule| rule.occurrences(zone.clone(), after))
            .chain(std::iter::once(
                Box::new(included.into_iter()) as Occurrences,
            ))
            .collect();
        merged(sources)
            .filter(not_repeated())
            .filter(move |occurrence| !excluded.contains(occurrence))
            .skip_while(move |occurrence| *occurrence <= after)
    }
}

// The sources' occurrences in one order; each source is already in order.
fn merged(sources: Vec<Occurrences>) -> impl Iterator<Item = Timestamp> {
    let mut sources: Vec<_> = sources.into_iter().map(Iterator::peekable).collect();
    std::iter::from_fn(move || {
        sources
            .iter_mut()
            .filter_map(|source| source.peek().copied().map(|next| (next, source)))
            .min_by_key(|(next, _)| *next)
            .and_then(|(_, source)| source.next())
    })
}

/// Two RRULEs can land on the same instant; occurrences come in order, so a repeat is a neighbour.
fn not_repeated() -> impl FnMut(&Timestamp) -> bool {
    let mut last = None;
    move |occurrence| last.replace(*occurrence) != Some(*occurrence)
}

#[derive(Clone, Copy)]
struct Anchor {
    instant: Timestamp,
    wall: civil::DateTime,
}

// One RRULE line, its COUNT and UNTIL taken out so they apply to the occurrences this adapter
// places rather than to rrule's wall times.
#[derive(Clone)]
struct Rule {
    text: String,
    anchor: Anchor,
    count: Option<usize>,
    until: Option<Timestamp>,
    step: Step,
    real_time: bool,
    pins_hour: bool,
    clock: ClockFilter,
    skip: Option<skip::Skip>,
}

impl Rule {
    fn of(dtstart: &str, line: &str, anchor: Anchor) -> Result<Self, String> {
        let rewritten = skip::rewrite(line, anchor.wall)?;
        let line = rewritten.line.as_str();
        let set = format!("{dtstart}\n{line}")
            .parse::<RRuleSet>()
            .map_err(|error| error.to_string())?;
        let [rule] = set.get_rrule().as_slice() else {
            return Err(format!("{line} is not a single rule"));
        };
        let clock = ClockFilter::of(rule);
        let mut dropped = LIMITS.to_vec();
        dropped.extend(&clock.parts);
        Ok(Self {
            text: without(line, &dropped),
            anchor,
            count: rule
                .get_count()
                .map(|count| usize::try_from(count).unwrap_or(usize::MAX)),
            until: rule
                .get_until()
                .and_then(|until| Timestamp::from_unix_micros(until.timestamp_micros())),
            step: Step::of(rule),
            real_time: matches!(
                rule.get_freq(),
                Frequency::Hourly | Frequency::Minutely | Frequency::Secondly
            ),
            pins_hour: parts(line).any(|(name, _)| name.eq_ignore_ascii_case(BYHOUR)),
            clock,
            skip: rewritten.skip,
        })
    }

    // A COUNT counts from DTSTART, so a counted rule is walked from there; any other one from
    // `after`, which spares walking its whole past.
    fn occurrences(self, zone: jiff::tz::TimeZone, after: Timestamp) -> Occurrences {
        let from = if self.count.is_some() {
            self.anchor.instant
        } else {
            after.max(self.anchor.instant)
        };
        let limit = self.count.unwrap_or(usize::MAX);
        let until = self.until.unwrap_or(Timestamp::MAX);
        let walk: Occurrences = if self.real_time {
            Box::new(RealTimeWalk::new(self, zone, from))
        } else {
            Box::new(wall_clock(self, zone, from))
        };
        Box::new(
            walk.take(limit)
                .take_while(move |occurrence| *occurrence <= until),
        )
    }

    /// The anchor moved forward by whole periods to just before `near`, keeping the rule's phase,
    /// or left where it is when a month step could clamp its day.
    fn anchor_near(&self, anchor: civil::DateTime, near: civil::DateTime) -> civil::DateTime {
        if near <= anchor {
            return anchor;
        }
        let periods = self.step.periods_between(anchor, near);
        self.step.after(anchor, periods - 1).unwrap_or(anchor)
    }
}

// rrule skips an hour (or a minute) a MINUTELY (or SECONDLY) rule filters out one hour at a time
// rather than one INTERVAL at a time, which moves the rule's phase, so those filters are taken out
// of the rule and applied to its wall times here. Not with BYSETPOS, which picks among what they
// leave. The minutes and seconds rrule still filters are kept too, to tell which times of day the
// rule's steps can reach at all.
#[derive(Clone, Default)]
struct ClockFilter {
    hours: Vec<i64>,
    minutes: Vec<i64>,
    seconds: Vec<i64>,
    parts: Vec<&'static str>,
}

impl ClockFilter {
    fn of(rule: &rrule::RRule) -> Self {
        let sub_hourly = matches!(
            rule.get_freq(),
            Frequency::Minutely | Frequency::Secondly
        );
        if !sub_hourly || !rule.get_by_set_pos().is_empty() {
            return Self::default();
        }
        let values = |values: &[u8]| {
            values
                .iter()
                .map(|value| i64::from(*value))
                .collect::<Vec<_>>()
        };
        let hours = values(rule.get_by_hour());
        let minutes = values(rule.get_by_minute());
        let parts = [
            (BYHOUR, !hours.is_empty()),
            (
                BYMINUTE,
                rule.get_freq() == Frequency::Secondly && !minutes.is_empty(),
            ),
        ]
        .into_iter()
        .filter_map(|(name, taken)| taken.then_some(name))
        .collect();
        Self {
            hours,
            minutes,
            seconds: values(rule.get_by_second()),
            parts,
        }
    }

    fn admits(&self, wall: civil::DateTime) -> bool {
        self.admits_time(seconds_of_day(wall))
    }

    fn admits_time(&self, of_day: i64) -> bool {
        let allows = |values: &[i64], value: i64| values.is_empty() || values.contains(&value);
        allows(&self.hours, of_day / 3600)
            && allows(&self.minutes, of_day / 60 % 60)
            && allows(&self.seconds, of_day % 60)
    }

    // Steps of a fixed number of seconds from `anchor` reach the times of day congruent to it
    // modulo the step's gcd with a day, and no other.
    fn reaches(&self, anchor: civil::DateTime, step: Step) -> bool {
        let Step::Seconds(seconds) = step else {
            return true;
        };
        if self.parts.is_empty() {
            return true;
        }
        let spacing = gcd(seconds, SECONDS_IN_A_DAY);
        let first = seconds_of_day(anchor) % spacing;
        (0..SECONDS_IN_A_DAY / spacing).any(|index| self.admits_time(first + index * spacing))
    }
}

fn seconds_of_day(wall: civil::DateTime) -> i64 {
    i64::from(wall.hour()) * 3600 + i64::from(wall.minute()) * 60 + i64::from(wall.second())
}

fn gcd(first: i64, second: i64) -> i64 {
    std::iter::successors(Some((first, second)), |(a, b)| {
        (*b != 0).then(|| (*b, a % b))
    })
    .last()
    .map_or(1, |(a, _)| a.max(1))
}

// The occurrences of a rule that steps by the day or more: its wall times, each at the instant it
// shows in `zone`. A wall time a spring-forward gap skips does not happen (RFC 5545 3.3.10), and
// one a fall-back overlap repeats runs once, at its first pass.
fn wall_clock(
    rule: Rule,
    zone: jiff::tz::TimeZone,
    from: Timestamp,
) -> impl Iterator<Item = Timestamp> {
    let near = zone.to_datetime(time::to_jiff(from));
    let anchor = rule.anchor_near(rule.anchor.wall, near);
    let skip = rule.skip;
    walls(&rule.text, anchor)
        .flat_map(move |wall| {
            skip.as_ref()
                .map_or_else(|| vec![wall], |skip| skip.place(wall))
        })
        .filter_map(move |wall| {
            let placed = match zone.to_ambiguous_timestamp(wall).offset() {
                AmbiguousOffset::Unambiguous { offset } => offset.to_timestamp(wall),
                AmbiguousOffset::Fold { before, .. } => before.to_timestamp(wall),
                AmbiguousOffset::Gap { .. } => return None,
            };
            placed.ok().and_then(time::from_jiff)
        })
}

// The occurrences of a rule that steps by the hour or less: in each UTC-offset period of the zone,
// the rule's wall times from its anchor read at that offset, which keeps its steps in real time
// and reads its BYxxx parts in local time.
struct RealTimeWalk {
    rule: Rule,
    zone: jiff::tz::TimeZone,
    cursor: Option<jiff::Timestamp>,
    period: Option<Period>,
    unreachable: Vec<Offset>,
    refused_since: Option<jiff::Timestamp>,
}

struct Period {
    walls: Box<dyn Iterator<Item = civil::DateTime>>,
    offset: Offset,
    from: jiff::Timestamp,
    end: Option<jiff::Timestamp>,
    reachable: bool,
}

impl RealTimeWalk {
    fn new(rule: Rule, zone: jiff::tz::TimeZone, from: Timestamp) -> Self {
        Self {
            rule,
            zone,
            cursor: Some(time::to_jiff(from)),
            period: None,
            unreachable: Vec::new(),
            refused_since: None,
        }
    }

    fn period(&self, from: jiff::Timestamp) -> Period {
        let offset = self.zone.to_offset(from);
        let anchor = offset.to_datetime(time::to_jiff(self.rule.anchor.instant));
        let anchor = self.rule.anchor_near(anchor, offset.to_datetime(from));
        Period {
            walls: Box::new(walls(&self.rule.text, anchor)),
            offset,
            from,
            end: self
                .zone
                .following(from)
                .next()
                .map(|transition| transition.timestamp()),
            reachable: self.rule.clock.reaches(anchor, self.rule.step),
        }
    }

    // A period whose steps reach no time of day the rule allows is passed over; once every offset
    // the zone moves between has been, the rule has nothing left.
    fn open(&mut self, from: jiff::Timestamp) -> Option<()> {
        let period = self.period(from);
        if period.reachable {
            self.period = Some(period);
            return Some(());
        }
        if self.unreachable.contains(&period.offset) {
            return None;
        }
        self.unreachable.push(period.offset);
        self.cursor = period.end;
        Some(())
    }

    // Steps can reach an allowed time of day only on days the rule's date filters skip; years of
    // refused wall times mean they always will.
    fn refuses_for_good(&mut self, instant: jiff::Timestamp) -> bool {
        let since = *self.refused_since.get_or_insert(instant);
        instant.duration_since(since) > REFUSAL_HORIZON
    }

    // A rule that pins its hours runs a repeated wall time once, as cron does, rather than in
    // both passes of a fall-back overlap.
    fn is_second_pass(&self, wall: civil::DateTime, offset: Offset) -> bool {
        self.rule.pins_hour
            && matches!(
                self.zone.to_ambiguous_timestamp(wall).offset(),
                AmbiguousOffset::Fold { after, .. } if after == offset
            )
    }

    // Past the end of a period, the next one worth reading is the one holding the occurrence its
    // phase pointed at, less a margin for the shift in phase: periods with nothing are skipped.
    fn next_from(&self, end: jiff::Timestamp, pointed: jiff::Timestamp) -> jiff::Timestamp {
        pointed
            .checked_sub(self.rule.step.span())
            .and_then(|back| back.checked_sub(PHASE_MARGIN))
            .map_or(end, |back| back.max(end))
    }
}

impl Iterator for RealTimeWalk {
    type Item = Timestamp;

    fn next(&mut self) -> Option<Timestamp> {
        loop {
            let Some(period) = self.period.as_mut() else {
                let from = self.cursor.take()?;
                self.open(from)?;
                continue;
            };
            let wall = period.walls.next()?;
            let offset = period.offset;
            let Ok(instant) = offset.to_timestamp(wall) else {
                continue;
            };
            if instant < period.from {
                continue;
            }
            if let Some(end) = period.end.filter(|end| instant >= *end) {
                self.cursor = Some(self.next_from(end, instant));
                self.period = None;
                continue;
            }
            if !self.rule.clock.admits(wall) {
                if self.refuses_for_good(instant) {
                    return None;
                }
                continue;
            }
            if self.is_second_pass(wall, offset) {
                continue;
            }
            self.refused_since = None;
            self.unreachable.clear();
            return time::from_jiff(instant);
        }
    }
}

// The wall times of `text` recurring from `anchor`, read in UTC so that none is skipped or
// repeated.
fn walls(text: &str, anchor: civil::DateTime) -> impl Iterator<Item = civil::DateTime> + use<> {
    format!(
        "DTSTART:{}Z\n{text}",
        anchor.strftime(ICAL_FORMAT)
    )
    .parse::<RRuleSet>()
    .ok()
    .into_iter()
    .flat_map(|set| (&set).into_iter())
    .map_while(|occurrence| wall_time(occurrence.timestamp_micros()))
}

fn is_rrule(line: &str) -> bool {
    line.get(..RRULE.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(RRULE))
}

fn parts(line: &str) -> impl Iterator<Item = (&str, &str)> {
    line.split_once(':')
        .map_or("", |(_, body)| body)
        .split(';')
        .filter_map(|part| part.split_once('='))
        .map(|(name, value)| (name.trim(), value))
}

fn without(line: &str, dropped: &[&str]) -> String {
    let kept: Vec<String> = parts(line)
        .filter(|(name, _)| !dropped.iter().any(|drop| name.eq_ignore_ascii_case(drop)))
        .map(|(name, value)| format!("{name}={value}"))
        .collect();
    format!("{RRULE}:{}", kept.join(";"))
}

fn instant_of(micros: i64) -> Result<Timestamp, String> {
    Timestamp::from_unix_micros(micros).ok_or_else(|| "DTSTART is out of range".to_string())
}

fn instants(micros: impl Iterator<Item = i64>) -> Vec<Timestamp> {
    micros.filter_map(Timestamp::from_unix_micros).collect()
}

// A rule's period: a fixed number of seconds, or a number of months.
#[derive(Clone, Copy)]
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

    fn span(self) -> SignedDuration {
        match self {
            Self::Seconds(seconds) => SignedDuration::from_secs(seconds),
            Self::Months(_) => SignedDuration::ZERO,
        }
    }

    fn periods_between(self, start: civil::DateTime, end: civil::DateTime) -> i64 {
        match self {
            Self::Seconds(seconds) => end.duration_since(start).as_secs() / seconds,
            Self::Months(months) => {
                (i64::from(end.year() - start.year()) * 12 + i64::from(end.month())
                    - i64::from(start.month()))
                    / months
            }
        }
    }

    fn after(self, start: civil::DateTime, periods: i64) -> Option<civil::DateTime> {
        if periods <= 0 {
            return None;
        }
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

//! iCalendar recurrence rules (RFC 5545), the other kind of schedule beside cron.

use chrono::{DateTime, Datelike, Months, NaiveDateTime, Utc};
use chrono_tz::Tz;
use rrule::{Frequency, RRuleSet};

use crate::Error;

/// Where a rule with no DTSTART of its own recurs from: midnight of 1970-01-01 in the schedule's
/// timezone, the same in every process, so INTERVAL keeps its phase across restarts.
const EPOCH_DTSTART: &str = "19700101T000000";
const ICAL_FORMAT: &str = "%Y%m%dT%H%M%S";
const PROPERTIES: [&str; 4] = ["DTSTART", "RRULE", "RDATE", "EXDATE"];

/// A validated recurrence rule: RRULE lines with optional DTSTART, RDATE and EXDATE.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecurrenceRule {
    text: String,
    dtstart: Option<String>,
    lines: Vec<String>,
}

/// True when `expression` reads as a recurrence rule rather than cron: a property at the head of
/// a line, or a FREQ part. No cron field contains `=`, `:` or `;`.
pub(crate) fn is_rule(expression: &str) -> bool {
    expression.lines().any(|line| {
        let line = line.trim();
        property_of(line).is_some() || line.split(';').any(|part| part.trim().starts_with("FREQ="))
    })
}

fn property_of(line: &str) -> Option<&str> {
    let end = line.find([':', ';'])?;
    let name = &line[..end];
    let mut chars = name.chars();
    let valid = chars
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic())
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '-');
    valid.then_some(name)
}

impl RecurrenceRule {
    /// The rule as written.
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// Parses and checks a rule; `timezone` resolves a floating DTSTART.
    pub(crate) fn parse(expression: &str, timezone: Tz) -> Result<Self, Error> {
        let invalid = |reason: &str| Error::InvalidCron(format!("{expression}: {reason}"));
        let mut dtstart = None;
        let mut lines = Vec::new();
        for line in expression
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
        {
            match property_of(line).map(str::to_ascii_uppercase) {
                None => lines.push(format!("RRULE:{line}")),
                Some(name) if name == "DTSTART" => dtstart = Some(line.to_string()),
                Some(name) if PROPERTIES.contains(&name.as_str()) => lines.push(line.to_string()),
                Some(name) => {
                    return Err(invalid(&format!(
                        "unsupported property {name}"
                    )));
                }
            }
        }
        if !lines
            .iter()
            .any(|line| line.to_ascii_uppercase().starts_with("RRULE"))
        {
            return Err(invalid("needs an RRULE"));
        }
        let rule = Self {
            text: expression.trim().to_string(),
            dtstart,
            lines,
        };
        rule.set(timezone, None)
            .map(|_| rule)
            .map_err(|error| invalid(&error.to_string()))
    }

    /// The DTSTART line: the rule's own, with a floating one placed in `timezone`, or the epoch.
    fn dtstart_line(&self, timezone: Tz) -> String {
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
        timezone: Tz,
        near: Option<DateTime<Utc>>,
    ) -> Result<RRuleSet, rrule::RRuleError> {
        let build =
            |dtstart: &str| format!("{dtstart}\n{}", self.lines.join("\n")).parse::<RRuleSet>();
        let set = build(&self.dtstart_line(timezone))?;
        match near.and_then(|near| reanchored(&set, near)) {
            Some(moved) => build(&moved),
            None => Ok(set),
        }
    }

    /// Occurrences after `after` and up to `until`, in order.
    pub(crate) fn occurrences(
        &self,
        timezone: Tz,
        after: DateTime<Utc>,
        until: DateTime<Utc>,
    ) -> Vec<DateTime<Utc>> {
        self.set(timezone, Some(after))
            .map(|set| {
                (&set)
                    .into_iter()
                    .map(|occurrence| occurrence.with_timezone(&Utc))
                    .skip_while(|occurrence| *occurrence <= after)
                    .take_while(|occurrence| *occurrence <= until)
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The last occurrence at or before `before` and after `since`.
    pub(crate) fn previous(
        &self,
        timezone: Tz,
        since: DateTime<Utc>,
        before: DateTime<Utc>,
    ) -> Option<DateTime<Utc>> {
        self.occurrences(timezone, since, before).last().copied()
    }

    /// The next `count` occurrences after `from`.
    pub(crate) fn upcoming(
        &self,
        timezone: Tz,
        from: DateTime<Utc>,
        count: usize,
    ) -> Vec<DateTime<Utc>> {
        self.set(timezone, Some(from))
            .map(|set| {
                (&set)
                    .into_iter()
                    .map(|occurrence| occurrence.with_timezone(&Utc))
                    .skip_while(|occurrence| *occurrence <= from)
                    .take(count)
                    .collect()
            })
            .unwrap_or_default()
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

#[cfg(test)]
mod tests {
    use super::*;

    fn at(text: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(text).unwrap().to_utc()
    }

    #[test]
    fn tells_rules_from_cron() {
        assert!(is_rule("FREQ=DAILY;BYHOUR=9"));
        assert!(is_rule("RRULE:FREQ=WEEKLY"));
        assert!(is_rule(
            "DTSTART:20260101T090000Z\nRRULE:FREQ=DAILY"
        ));
        assert!(!is_rule("0 9 * * *"));
        assert!(!is_rule("*/10 * * * * *"));
    }

    #[test]
    fn a_bare_rule_recurs_from_midnight_in_its_timezone() {
        let rule = RecurrenceRule::parse(
            "FREQ=DAILY;BYHOUR=9;BYMINUTE=0;BYSECOND=0",
            Tz::Europe__Madrid,
        )
        .unwrap();
        let next = rule.upcoming(
            Tz::Europe__Madrid,
            at("2026-03-02T10:00:00Z"),
            2,
        );
        assert_eq!(
            next,
            vec![at("2026-03-03T08:00:00Z"), at("2026-03-04T08:00:00Z")]
        );
    }

    #[test]
    fn keeps_the_phase_of_an_interval_far_from_the_epoch() {
        let rule = RecurrenceRule::parse("FREQ=MINUTELY;INTERVAL=7", Tz::UTC).unwrap();
        let next = rule.upcoming(Tz::UTC, at("2026-03-02T10:00:00Z"), 3);
        let epoch = at("1970-01-01T00:00:00Z");
        assert!(
            next.iter()
                .all(|occurrence| (*occurrence - epoch).num_seconds() % (7 * 60) == 0)
        );
        assert!(next[0] > at("2026-03-02T10:00:00Z") && next[0] <= at("2026-03-02T10:07:00Z"));
    }

    #[test]
    fn honours_count_and_exdate() {
        let rule = RecurrenceRule::parse(
            "DTSTART:20260101T090000Z\nRRULE:FREQ=DAILY;COUNT=3\nEXDATE:20260102T090000Z",
            Tz::UTC,
        )
        .unwrap();
        let all = rule.occurrences(
            Tz::UTC,
            at("2025-12-31T00:00:00Z"),
            at("2026-12-31T00:00:00Z"),
        );
        assert_eq!(
            all,
            vec![at("2026-01-01T09:00:00Z"), at("2026-01-03T09:00:00Z")]
        );
    }

    #[test]
    fn rejects_unknown_properties_and_missing_rules() {
        assert!(
            RecurrenceRule::parse(
                "DTSRAT:20260101T090000Z\nRRULE:FREQ=DAILY",
                Tz::UTC
            )
            .is_err()
        );
        assert!(RecurrenceRule::parse("RDATE:20260101T090000Z", Tz::UTC).is_err());
        assert!(RecurrenceRule::parse("FREQ=SOMETIMES", Tz::UTC).is_err());
    }
}

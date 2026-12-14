//! iCalendar recurrence rules (RFC 5545), the other kind of schedule beside cron.

use super::{TimeZone, Timestamp};
use crate::{Error, adapters::RuleEngine};

const PROPERTIES: [&str; 4] = ["DTSTART", "RRULE", "RDATE", "EXDATE"];

/// Where a schedule's occurrences come from: the port the cron and recurrence-rule adapters
/// implement. Every instant is UTC; `timezone` is where the expression is read.
pub(crate) trait Recurrence {
    /// Occurrences after `after` and up to `until`, in order.
    fn occurrences(&self, timezone: TimeZone, after: Timestamp, until: Timestamp)
    -> Vec<Timestamp>;

    /// The last occurrence after `since` and at or before `before`.
    fn previous(
        &self,
        timezone: TimeZone,
        since: Timestamp,
        before: Timestamp,
    ) -> Option<Timestamp>;

    /// The next `count` occurrences after `from`.
    fn upcoming(&self, timezone: TimeZone, from: Timestamp, count: usize) -> Vec<Timestamp>;
}

/// A validated recurrence rule: RRULE lines with optional DTSTART, RDATE and EXDATE.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecurrenceRule {
    text: String,
    engine: RuleEngine,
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
    pub(crate) fn parse(expression: &str, timezone: TimeZone) -> Result<Self, Error> {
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
        RuleEngine::new(dtstart, lines, timezone)
            .map(|engine| Self {
                text: expression.trim().to_string(),
                engine,
            })
            .map_err(|reason| invalid(&reason))
    }
}

impl Recurrence for RecurrenceRule {
    fn occurrences(
        &self,
        timezone: TimeZone,
        after: Timestamp,
        until: Timestamp,
    ) -> Vec<Timestamp> {
        self.engine.occurrences(timezone, after, until)
    }

    fn previous(
        &self,
        timezone: TimeZone,
        since: Timestamp,
        before: Timestamp,
    ) -> Option<Timestamp> {
        self.engine.previous(timezone, since, before)
    }

    fn upcoming(&self, timezone: TimeZone, from: Timestamp, count: usize) -> Vec<Timestamp> {
        self.engine.upcoming(timezone, from, count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(text: &str) -> Timestamp {
        text.parse().unwrap()
    }

    fn madrid() -> TimeZone {
        "Europe/Madrid".parse().unwrap()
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
            madrid(),
        )
        .unwrap();
        let next = rule.upcoming(madrid(), at("2026-03-02T10:00:00Z"), 2);
        assert_eq!(
            next,
            vec![at("2026-03-03T08:00:00Z"), at("2026-03-04T08:00:00Z")]
        );
    }

    #[test]
    fn keeps_the_phase_of_an_interval_far_from_the_epoch() {
        let rule = RecurrenceRule::parse(
            "FREQ=MINUTELY;INTERVAL=7",
            TimeZone::UTC,
        )
        .unwrap();
        let next = rule.upcoming(
            TimeZone::UTC,
            at("2026-03-02T10:00:00Z"),
            3,
        );
        let epoch = at("1970-01-01T00:00:00Z");
        assert!(
            next.iter()
                .all(|occurrence| occurrence.micros_since(epoch) % (7 * 60 * 1_000_000) == 0)
        );
        assert!(next[0] > at("2026-03-02T10:00:00Z") && next[0] <= at("2026-03-02T10:07:00Z"));
    }

    #[test]
    fn honours_count_and_exdate() {
        let rule = RecurrenceRule::parse(
            "DTSTART:20260101T090000Z\nRRULE:FREQ=DAILY;COUNT=3\nEXDATE:20260102T090000Z",
            TimeZone::UTC,
        )
        .unwrap();
        let all = rule.occurrences(
            TimeZone::UTC,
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
                TimeZone::UTC
            )
            .is_err()
        );
        assert!(RecurrenceRule::parse("RDATE:20260101T090000Z", TimeZone::UTC).is_err());
        assert!(RecurrenceRule::parse("FREQ=SOMETIMES", TimeZone::UTC).is_err());
    }
}

#[cfg(test)]
mod dst_probe {
    use super::*;
    use crate::domain::CronExpression;

    fn at(text: &str) -> Timestamp {
        text.parse().unwrap()
    }

    #[test]
    fn dst_probe() {
        let madrid: TimeZone = "Europe/Madrid".parse().unwrap();
        let show = |label: &str, v: Vec<Timestamp>| {
            println!("{label}: {}", v.iter().map(|t| t.to_string()).collect::<Vec<_>>().join(" "))
        };
        for cron in ["30 2 * * *", "0 * * * *", "0 2 * * *", "0 3 * * *", "*/30 * * * *"] {
            let c = CronExpression::try_from(cron).unwrap();
            show(&format!("cron {cron} spring"), c.upcoming(madrid, at("2026-03-28T23:00:00Z"), 5));
            show(&format!("cron {cron} fall"), c.upcoming(madrid, at("2026-10-24T23:00:00Z"), 6));
            println!("cron {cron} prev spring {:?}", c.previous(madrid, at("2026-03-28T00:00:00Z"), at("2026-03-29T01:59:00Z")));
            println!("cron {cron} prev fall {:?}", c.previous(madrid, at("2026-10-24T00:00:00Z"), at("2026-10-25T01:45:00Z")));
            println!("cron {cron} prev fall2 {:?}", c.previous(madrid, at("2026-10-24T00:00:00Z"), at("2026-10-25T00:45:00Z")));
        }
        for rule in ["FREQ=DAILY;BYHOUR=2;BYMINUTE=30;BYSECOND=0", "FREQ=HOURLY", "FREQ=MINUTELY;INTERVAL=30", "DTSTART;TZID=Europe/Madrid:20260320T023000\nRRULE:FREQ=DAILY", "FREQ=WEEKLY;BYDAY=SU;BYHOUR=2;BYMINUTE=30;BYSECOND=0"] {
            let r = RecurrenceRule::parse(rule, madrid).unwrap();
            show(&format!("rrule {rule:?} spring"), r.upcoming(madrid, at("2026-03-28T23:00:00Z"), 5));
            show(&format!("rrule {rule:?} fall"), r.upcoming(madrid, at("2026-10-24T23:00:00Z"), 6));
            println!("rrule {rule:?} prev spring {:?}", r.previous(madrid, at("2026-03-28T00:00:00Z"), at("2026-03-29T01:59:00Z")));
            println!("rrule {rule:?} prev fall {:?}", r.previous(madrid, at("2026-10-24T00:00:00Z"), at("2026-10-25T01:45:00Z")));
        }
    }
}

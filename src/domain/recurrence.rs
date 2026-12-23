//! iCalendar recurrence rules (RFC 5545), the other kind of schedule beside cron.

use std::fmt::Display;

use super::{TimeZone, Timestamp, engines::RuleEngine};
use crate::Error;

const PROPERTIES: [&str; 4] = [DTSTART, RRULE, "RDATE", "EXDATE"];
const DTSTART: &str = "DTSTART";
const RRULE: &str = "RRULE";
const COUNT: &str = "COUNT";

enum Part {
    Start(String),
    Rule(String),
}

impl Part {
    // A bare rule line reads as an RRULE; any property but the supported ones is refused.
    fn of(line: &str) -> Result<Self, String> {
        match property_of(line).map(str::to_ascii_uppercase) {
            None => Ok(Self::Rule(format!("{RRULE}:{line}"))),
            Some(name) if name == DTSTART => Ok(Self::Start(line.to_string())),
            Some(name) if PROPERTIES.contains(&name.as_str()) => Ok(Self::Rule(line.to_string())),
            Some(name) => Err(format!("unsupported property {name}")),
        }
    }
}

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

fn is_rrule(line: &str) -> bool {
    line.get(..RRULE.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(RRULE))
}

fn counts(line: &str) -> bool {
    is_rrule(line)
        && line.split([':', ';']).skip(1).any(|part| {
            part.split_once('=')
                .is_some_and(|(name, _)| name.trim().eq_ignore_ascii_case(COUNT))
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
        let invalid = |reason: &dyn Display| Error::InvalidCron(format!("{expression}: {reason}"));
        let parts = expression
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(Part::of)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|reason| invalid(&reason))?;
        let dtstart = parts.iter().rev().find_map(|part| match part {
            Part::Start(line) => Some(line.clone()),
            Part::Rule(_) => None,
        });
        let lines: Vec<String> = parts
            .into_iter()
            .filter_map(|part| match part {
                Part::Rule(line) => Some(line),
                Part::Start(_) => None,
            })
            .collect();
        if !lines.iter().any(|line| is_rrule(line)) {
            return Err(invalid(&"needs an RRULE"));
        }
        // COUNT counts from DTSTART, so on the epoch anchor every count is long spent and the
        // schedule would never send anything.
        if dtstart.is_none() && lines.iter().any(|line| counts(line)) {
            return Err(invalid(
                &"uses COUNT, which counts occurrences from DTSTART, so it needs a DTSTART of its own",
            ));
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
    fn a_rule_refuses_an_unknown_property_and_a_missing_rrule() {
        let unknown = RecurrenceRule::parse(
            "X-FOO:bar\nRRULE:FREQ=DAILY",
            TimeZone::UTC,
        );
        assert!(
            matches!(unknown, Err(Error::InvalidCron(reason)) if reason.ends_with("unsupported property X-FOO"))
        );
        let no_rule = RecurrenceRule::parse(
            "DTSTART:20260101T090000Z",
            TimeZone::UTC,
        );
        assert!(
            matches!(no_rule, Err(Error::InvalidCron(reason)) if reason.ends_with("needs an RRULE"))
        );
        let lowercase = RecurrenceRule::parse("rrule:FREQ=DAILY", TimeZone::UTC);
        assert!(lowercase.is_ok());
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
    fn a_count_needs_a_dtstart_of_its_own() {
        for rule in [
            "FREQ=DAILY;COUNT=3",
            "RRULE:FREQ=DAILY;count=3",
            "RRULE:COUNT=3;FREQ=DAILY",
        ] {
            assert!(
                matches!(
                    RecurrenceRule::parse(rule, TimeZone::UTC),
                    Err(Error::InvalidCron(reason)) if reason.ends_with("uses COUNT, which counts occurrences from DTSTART, so it needs a DTSTART of its own")
                ),
                "{rule}"
            );
        }
        assert!(
            RecurrenceRule::parse(
                "DTSTART:20260101T090000Z\nRRULE:FREQ=DAILY;COUNT=3",
                TimeZone::UTC
            )
            .is_ok()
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

    // Europe/Madrid springs forward on 2026-03-29 (02:00 to 03:00, UTC+1 to UTC+2) and falls
    // back on 2026-10-25 (03:00 to 02:00).
    const SPRING_EVE: &str = "2026-03-28T23:00:00Z";
    const FALL_EVE: &str = "2026-10-24T23:00:00Z";

    fn cron_upcoming(expression: &str, from: &str, count: usize) -> Vec<Timestamp> {
        crate::domain::CronExpression::try_from(expression)
            .unwrap()
            .upcoming(madrid(), at(from), count)
    }

    fn rule_upcoming(rule: &str, from: &str, count: usize) -> Vec<Timestamp> {
        RecurrenceRule::parse(rule, madrid())
            .unwrap()
            .upcoming(madrid(), at(from), count)
    }

    #[test]
    fn a_cron_time_lost_in_the_spring_gap_runs_once_when_the_gap_ends() {
        assert_eq!(
            cron_upcoming("30 2 * * *", SPRING_EVE, 2),
            vec![at("2026-03-29T01:00:00Z"), at("2026-03-30T00:30:00Z")]
        );
    }

    #[test]
    fn a_cron_time_repeated_in_the_fall_overlap_runs_once_at_its_first_occurrence() {
        assert_eq!(
            cron_upcoming("30 2 * * *", FALL_EVE, 2),
            vec![at("2026-10-25T00:30:00Z"), at("2026-10-26T01:30:00Z")]
        );
    }

    #[test]
    fn an_hourly_cron_runs_every_real_hour_across_both_transitions() {
        assert_eq!(
            cron_upcoming("0 * * * *", SPRING_EVE, 3),
            vec![
                at("2026-03-29T00:00:00Z"),
                at("2026-03-29T01:00:00Z"),
                at("2026-03-29T02:00:00Z")
            ]
        );
        assert_eq!(
            cron_upcoming("0 * * * *", FALL_EVE, 3),
            vec![
                at("2026-10-25T00:00:00Z"),
                at("2026-10-25T01:00:00Z"),
                at("2026-10-25T02:00:00Z")
            ]
        );
    }

    #[test]
    fn a_rule_time_lost_in_the_spring_gap_is_skipped() {
        assert_eq!(
            rule_upcoming(
                "FREQ=DAILY;BYHOUR=2;BYMINUTE=30;BYSECOND=0",
                SPRING_EVE,
                2
            ),
            vec![at("2026-03-30T00:30:00Z"), at("2026-03-31T00:30:00Z")]
        );
        assert_eq!(
            rule_upcoming(
                "FREQ=HOURLY;BYHOUR=2",
                "2026-03-28T00:00:00Z",
                2
            ),
            vec![at("2026-03-28T01:00:00Z"), at("2026-03-30T00:00:00Z")]
        );
        assert_eq!(
            rule_upcoming(
                "FREQ=DAILY;BYHOUR=2,3;BYMINUTE=30",
                "2026-03-28T00:00:00Z",
                4
            ),
            vec![
                at("2026-03-28T01:30:00Z"),
                at("2026-03-28T02:30:00Z"),
                at("2026-03-29T01:30:00Z"),
                at("2026-03-30T00:30:00Z")
            ]
        );
    }

    #[test]
    fn a_time_lost_in_the_spring_gap_does_not_count() {
        assert_eq!(
            rule_upcoming(
                "DTSTART;TZID=Europe/Madrid:20260327T023000\nRRULE:FREQ=DAILY;COUNT=4",
                "2026-03-26T00:00:00Z",
                6
            ),
            vec![
                at("2026-03-27T01:30:00Z"),
                at("2026-03-28T01:30:00Z"),
                at("2026-03-30T00:30:00Z"),
                at("2026-03-31T00:30:00Z")
            ]
        );
    }

    #[test]
    fn an_hourly_interval_steps_in_real_hours_in_summer_and_winter() {
        for from in ["2026-01-01T00:00:00Z", "2026-07-01T00:00:00Z"] {
            assert_eq!(
                rule_upcoming("FREQ=HOURLY;INTERVAL=2", from, 2),
                vec![
                    at(&from.replace("00:00:00", "01:00:00")),
                    at(&from.replace("00:00:00", "03:00:00"))
                ],
                "{from}"
            );
        }
    }

    #[test]
    fn an_interval_steps_in_real_time_across_both_transitions() {
        let every_two_hours = |from: &str, day: &str| {
            assert_eq!(
                rule_upcoming("FREQ=HOURLY;INTERVAL=2", from, 5),
                vec![
                    at(&from.replace("20:00", "21:00")),
                    at(&from.replace("20:00", "23:00")),
                    at(&format!("{day}T01:00:00Z")),
                    at(&format!("{day}T03:00:00Z")),
                    at(&format!("{day}T05:00:00Z"))
                ]
            );
        };
        every_two_hours("2026-10-24T20:00:00Z", "2026-10-25");
        every_two_hours("2026-03-28T20:00:00Z", "2026-03-29");
        assert_eq!(
            rule_upcoming(
                "FREQ=MINUTELY;INTERVAL=90",
                FALL_EVE.replace("23:00", "22:00").as_str(),
                4
            ),
            vec![
                at("2026-10-24T23:00:00Z"),
                at("2026-10-25T00:30:00Z"),
                at("2026-10-25T02:00:00Z"),
                at("2026-10-25T03:30:00Z")
            ]
        );
    }

    #[test]
    fn a_real_time_interval_reads_its_filters_in_local_time() {
        assert_eq!(
            rule_upcoming(
                "FREQ=MINUTELY;INTERVAL=45;BYHOUR=9,10",
                "2026-07-05T00:00:00Z",
                4
            ),
            vec![
                at("2026-07-05T07:15:00Z"),
                at("2026-07-05T08:00:00Z"),
                at("2026-07-05T08:45:00Z"),
                at("2026-07-06T07:15:00Z")
            ]
        );
        assert_eq!(
            rule_upcoming(
                "FREQ=HOURLY;INTERVAL=2;BYDAY=SU",
                "2026-10-24T20:00:00Z",
                4
            ),
            vec![
                at("2026-10-24T23:00:00Z"),
                at("2026-10-25T01:00:00Z"),
                at("2026-10-25T03:00:00Z"),
                at("2026-10-25T05:00:00Z")
            ]
        );
    }

    fn utc_upcoming(rule: &str, from: &str, count: usize) -> Vec<String> {
        RecurrenceRule::parse(rule, TimeZone::UTC)
            .unwrap()
            .upcoming(TimeZone::UTC, at(from), count)
            .iter()
            .map(|occurrence| occurrence.to_string()[..10].to_string())
            .collect()
    }

    #[test]
    fn skip_backward_moves_a_missing_day_to_the_last_day_of_its_month() {
        assert_eq!(
            utc_upcoming(
                "RSCALE=GREGORIAN;FREQ=MONTHLY;BYMONTHDAY=31;SKIP=BACKWARD",
                "2026-01-01T00:00:00Z",
                6
            ),
            [
                "2026-01-31",
                "2026-02-28",
                "2026-03-31",
                "2026-04-30",
                "2026-05-31",
                "2026-06-30"
            ]
        );
        assert_eq!(
            utc_upcoming(
                "RSCALE=GREGORIAN;FREQ=MONTHLY;BYMONTHDAY=30,31;SKIP=BACKWARD",
                "2026-02-01T00:00:00Z",
                5
            ),
            [
                "2026-02-28",
                "2026-03-30",
                "2026-03-31",
                "2026-04-30",
                "2026-05-30"
            ]
        );
        assert_eq!(
            utc_upcoming(
                "RSCALE=GREGORIAN;FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=29;SKIP=BACKWARD",
                "2026-01-01T00:00:00Z",
                3
            ),
            ["2026-02-28", "2027-02-28", "2028-02-29"]
        );
    }

    #[test]
    fn skip_forward_moves_a_missing_day_to_the_first_day_of_the_next_month() {
        assert_eq!(
            utc_upcoming(
                "RSCALE=GREGORIAN;FREQ=MONTHLY;BYMONTHDAY=31;SKIP=FORWARD",
                "2026-01-01T00:00:00Z",
                6
            ),
            [
                "2026-01-31",
                "2026-03-01",
                "2026-03-31",
                "2026-05-01",
                "2026-05-31",
                "2026-07-01"
            ]
        );
        assert_eq!(
            utc_upcoming(
                "RSCALE=GREGORIAN;FREQ=MONTHLY;INTERVAL=2;BYMONTHDAY=31;SKIP=FORWARD",
                "2026-08-01T00:00:00Z",
                3
            ),
            ["2026-10-01", "2026-12-01", "2027-01-31"]
        );
        assert_eq!(
            utc_upcoming(
                "RSCALE=GREGORIAN;FREQ=MONTHLY;BYMONTHDAY=-30;SKIP=FORWARD",
                "2026-01-01T00:00:00Z",
                4
            ),
            ["2026-01-02", "2026-02-01", "2026-03-02", "2026-04-01"]
        );
    }

    #[test]
    fn skip_applies_to_the_day_dtstart_gives_and_counts_what_it_moves() {
        assert_eq!(
            utc_upcoming(
                "DTSTART:20260131T090000Z\nRRULE:RSCALE=GREGORIAN;FREQ=MONTHLY;SKIP=BACKWARD",
                "2026-01-01T00:00:00Z",
                4
            ),
            ["2026-01-31", "2026-02-28", "2026-03-31", "2026-04-30"]
        );
        assert_eq!(
            utc_upcoming(
                "DTSTART:20260131T090000Z\nRRULE:RSCALE=GREGORIAN;FREQ=MONTHLY;SKIP=FORWARD;COUNT=4",
                "2026-01-01T00:00:00Z",
                5
            ),
            ["2026-01-31", "2026-03-01", "2026-03-31", "2026-05-01"]
        );
        assert_eq!(
            utc_upcoming(
                "DTSTART:20240229T090000Z\nRRULE:RSCALE=GREGORIAN;FREQ=YEARLY;SKIP=FORWARD",
                "2024-01-01T00:00:00Z",
                3
            ),
            ["2024-02-29", "2025-03-01", "2026-03-01"]
        );
    }

    #[test]
    fn skip_omit_and_a_bare_gregorian_rscale_leave_missing_days_out() {
        for rule in [
            "RSCALE=GREGORIAN;FREQ=MONTHLY;BYMONTHDAY=31;SKIP=OMIT",
            "RSCALE=gregorian;FREQ=MONTHLY;BYMONTHDAY=31",
        ] {
            assert_eq!(
                utc_upcoming(rule, "2026-01-01T00:00:00Z", 3),
                ["2026-01-31", "2026-03-31", "2026-05-31"],
                "{rule}"
            );
        }
    }

    #[test]
    fn refuses_what_skip_cannot_honour() {
        let refused = |rule: &str, reason: &str| {
            assert!(
                matches!(
                    RecurrenceRule::parse(rule, TimeZone::UTC),
                    Err(Error::InvalidCron(text)) if text.contains(reason)
                ),
                "{rule}"
            );
        };
        refused(
            "FREQ=MONTHLY;BYMONTHDAY=31;SKIP=BACKWARD",
            "SKIP needs RSCALE",
        );
        refused(
            "RSCALE=HEBREW;FREQ=YEARLY;BYMONTHDAY=8",
            "RSCALE=HEBREW",
        );
        refused(
            "RSCALE=GREGORIAN;FREQ=MONTHLY;BYMONTHDAY=31;SKIP=SIDEWAYS",
            "SKIP=SIDEWAYS",
        );
        refused(
            "RSCALE=GREGORIAN;FREQ=MONTHLY;BYMONTHDAY=31;BYDAY=MO;SKIP=BACKWARD",
            "BYDAY",
        );
        refused(
            "RSCALE=GREGORIAN;FREQ=MONTHLY;BYMONTHDAY=31;BYSETPOS=1;SKIP=FORWARD",
            "BYSETPOS",
        );
    }

    #[test]
    fn a_rule_whose_steps_never_reach_its_hours_has_no_occurrences() {
        let started = std::time::Instant::now();
        assert_eq!(
            rule_upcoming(
                "DTSTART:20010203T090000Z\nRRULE:FREQ=MINUTELY;INTERVAL=8;BYHOUR=0;BYMINUTE=0",
                "2026-03-02T10:00:00Z",
                1
            ),
            vec![]
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
    }

    #[test]
    fn a_real_time_interval_honours_count_and_until() {
        assert_eq!(
            rule_upcoming(
                "DTSTART;TZID=Europe/Madrid:20260328T220000\nRRULE:FREQ=HOURLY;INTERVAL=2;COUNT=5",
                "2026-03-28T00:00:00Z",
                6
            ),
            vec![
                at("2026-03-28T21:00:00Z"),
                at("2026-03-28T23:00:00Z"),
                at("2026-03-29T01:00:00Z"),
                at("2026-03-29T03:00:00Z"),
                at("2026-03-29T05:00:00Z")
            ]
        );
        assert_eq!(
            rule_upcoming(
                "FREQ=HOURLY;INTERVAL=2;UNTIL=20261025T030000Z",
                "2026-10-24T20:00:00Z",
                6
            ),
            vec![
                at("2026-10-24T21:00:00Z"),
                at("2026-10-24T23:00:00Z"),
                at("2026-10-25T01:00:00Z"),
                at("2026-10-25T03:00:00Z")
            ]
        );
    }

    #[test]
    fn a_rule_time_repeated_in_the_fall_overlap_runs_once_at_its_first_occurrence() {
        assert_eq!(
            rule_upcoming(
                "FREQ=DAILY;BYHOUR=2;BYMINUTE=30;BYSECOND=0",
                FALL_EVE,
                2
            ),
            vec![at("2026-10-25T00:30:00Z"), at("2026-10-26T01:30:00Z")]
        );
    }

    #[test]
    fn an_hourly_rule_never_repeats_an_occurrence_in_the_spring_gap() {
        assert_eq!(
            rule_upcoming("FREQ=HOURLY", SPRING_EVE, 4),
            vec![
                at("2026-03-29T00:00:00Z"),
                at("2026-03-29T01:00:00Z"),
                at("2026-03-29T02:00:00Z"),
                at("2026-03-29T03:00:00Z")
            ]
        );
    }

    #[test]
    fn an_hourly_rule_runs_every_real_hour_across_the_fall_overlap() {
        assert_eq!(
            rule_upcoming("FREQ=HOURLY", FALL_EVE, 4),
            vec![
                at("2026-10-25T00:00:00Z"),
                at("2026-10-25T01:00:00Z"),
                at("2026-10-25T02:00:00Z"),
                at("2026-10-25T03:00:00Z")
            ]
        );
    }

    #[test]
    fn a_minutely_rule_runs_its_minutes_in_both_passes_of_the_fall_overlap() {
        assert_eq!(
            rule_upcoming(
                "FREQ=MINUTELY;BYMINUTE=0,30",
                "2026-10-25T00:15:00Z",
                4
            ),
            vec![
                at("2026-10-25T00:30:00Z"),
                at("2026-10-25T01:00:00Z"),
                at("2026-10-25T01:30:00Z"),
                at("2026-10-25T02:00:00Z")
            ]
        );
    }

    #[test]
    fn a_sub_daily_rule_that_pins_its_hour_runs_once_in_the_fall_overlap() {
        assert_eq!(
            rule_upcoming("FREQ=HOURLY;BYHOUR=2", FALL_EVE, 2),
            vec![at("2026-10-25T00:00:00Z"), at("2026-10-26T01:00:00Z")]
        );
    }

    #[test]
    fn an_rdate_in_the_fall_overlap_runs_once() {
        assert_eq!(
            rule_upcoming(
                "RRULE:FREQ=HOURLY\nRDATE:20261025T001500Z",
                FALL_EVE,
                4
            ),
            vec![
                at("2026-10-25T00:00:00Z"),
                at("2026-10-25T00:15:00Z"),
                at("2026-10-25T01:00:00Z"),
                at("2026-10-25T02:00:00Z")
            ]
        );
    }

    #[test]
    fn an_exdate_can_exclude_the_second_pass_alone() {
        assert_eq!(
            rule_upcoming(
                "RRULE:FREQ=HOURLY\nEXDATE:20261025T010000Z",
                FALL_EVE,
                3
            ),
            vec![
                at("2026-10-25T00:00:00Z"),
                at("2026-10-25T02:00:00Z"),
                at("2026-10-25T03:00:00Z")
            ]
        );
    }

    #[test]
    fn a_frequent_rule_read_from_inside_the_fall_overlap_still_has_occurrences() {
        assert_eq!(
            rule_upcoming(
                "FREQ=MINUTELY;BYHOUR=9;BYMINUTE=0",
                "2026-10-25T00:15:00Z",
                1
            ),
            vec![at("2026-10-25T08:00:00Z")]
        );
    }

    #[test]
    fn the_occurrences_of_the_second_pass_are_found_by_a_window_and_by_previous() {
        let rule = RecurrenceRule::parse("FREQ=HOURLY", madrid()).unwrap();
        assert_eq!(
            rule.occurrences(
                madrid(),
                at("2026-10-25T00:30:00Z"),
                at("2026-10-25T01:30:00Z")
            ),
            vec![at("2026-10-25T01:00:00Z")]
        );
        assert_eq!(
            rule.previous(
                madrid(),
                Timestamp::MIN,
                at("2026-10-25T01:30:00Z")
            ),
            Some(at("2026-10-25T01:00:00Z"))
        );
    }

    #[test]
    fn finds_the_previous_occurrence_of_a_frequent_rule_without_listing_its_whole_past() {
        let rule = RecurrenceRule::parse("FREQ=MINUTELY", madrid()).unwrap();
        let started = std::time::Instant::now();
        assert_eq!(
            rule.previous(
                madrid(),
                Timestamp::MIN,
                at("2026-03-02T10:00:30Z")
            ),
            Some(at("2026-03-02T10:00:00Z"))
        );
        assert_eq!(
            rule.previous(
                madrid(),
                at("2026-03-02T10:00:00Z"),
                at("2026-03-02T10:00:30Z")
            ),
            None
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
    }
}

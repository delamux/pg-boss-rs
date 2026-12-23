//! RSCALE and SKIP (RFC 7529) in the Gregorian calendar, which rrule does not read.
//!
//! rrule only knows RFC 5545, where a day a month lacks (the 31st of April, the 29th of February
//! in most years) produces nothing, which is what `SKIP=OMIT` means. For `BACKWARD` and `FORWARD`
//! the rule is also asked for each month's last day (or first, for a negative day), and an
//! occurrence there stands in for the missing one: on that day, or the day after (before).

use jiff::{ToSpan, civil};

use super::{RRULE, parts};

const RSCALE: &str = "RSCALE";
const SKIP: &str = "SKIP";
const FREQ: &str = "FREQ";
const BYMONTH: &str = "BYMONTH";
const BYMONTHDAY: &str = "BYMONTHDAY";
const GREGORIAN: &str = "GREGORIAN";
/// The RFC 7529 parts, which rrule does not read.
pub(super) const CALENDAR_PARTS: [&str; 2] = [RSCALE, SKIP];
const MONTHLY: &str = "MONTHLY";
const YEARLY: &str = "YEARLY";
// Parts that pick among the days of a month after SKIP has moved them, whose interplay with a
// moved day RFC 7529 leaves to the implementation: refused rather than guessed.
const PICKERS: [&str; 4] = ["BYDAY", "BYSETPOS", "BYYEARDAY", "BYWEEKNO"];
// Every month has these days, so only a day past them can be missing.
const SHORTEST_MONTH: i8 = 28;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Direction {
    Backward,
    Forward,
}

// Which end of the month a missing day falls off.
#[derive(Clone, Copy)]
enum Edge {
    End,
    Start,
}

/// The days of the month a rule asks for, and where a missing one moves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Skip {
    direction: Direction,
    days: Vec<i8>,
}

/// An RRULE line rrule can read, and the SKIP to apply to its wall times, if any.
pub(super) struct Rewritten {
    pub(super) line: String,
    pub(super) skip: Option<Skip>,
}

/// Reads RSCALE and SKIP off `line`; `start` is the DTSTART wall time, whose day a rule without
/// BYMONTHDAY recurs on.
pub(super) fn rewrite(line: &str, start: civil::DateTime) -> Result<Rewritten, String> {
    let named = |name: &str| {
        parts(line)
            .find(|(part, _)| part.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim().to_ascii_uppercase())
    };
    let skip = named(SKIP);
    let Some(rscale) = named(RSCALE) else {
        return match skip {
            Some(_) => Err("SKIP needs RSCALE".to_string()),
            None => Ok(Rewritten {
                line: line.to_string(),
                skip: None,
            }),
        };
    };
    if rscale != GREGORIAN {
        return Err(format!(
            "RSCALE={rscale} is not supported, only {GREGORIAN}"
        ));
    }
    let mut kept: Vec<(String, String)> = parts(line)
        .filter(|(name, _)| !name.eq_ignore_ascii_case(RSCALE) && !name.eq_ignore_ascii_case(SKIP))
        .map(|(name, value)| {
            (
                name.to_ascii_uppercase(),
                value.to_string(),
            )
        })
        .collect();
    let direction = match skip.as_deref() {
        None | Some("OMIT") => None,
        Some("BACKWARD") => Some(Direction::Backward),
        Some("FORWARD") => Some(Direction::Forward),
        Some(other) => return Err(format!("SKIP={other} is not supported")),
    };
    let skip = match direction {
        Some(direction) => moved_days(&mut kept, direction, start)?,
        None => None,
    };
    Ok(Rewritten {
        line: joined(&kept),
        skip,
    })
}

// The days a monthly or yearly rule asks for, made explicit, with the edge of the month that
// stands in for a missing one added to what rrule is asked for.
fn moved_days(
    kept: &mut Vec<(String, String)>,
    direction: Direction,
    start: civil::DateTime,
) -> Result<Option<Skip>, String> {
    let value = |name: &str| {
        kept.iter()
            .find(|(part, _)| part == name)
            .map(|(_, value)| value.to_ascii_uppercase())
    };
    let frequency = value(FREQ).unwrap_or_default();
    if frequency != MONTHLY && frequency != YEARLY {
        return Ok(None);
    }
    if let Some(picker) = PICKERS.iter().find(|picker| value(picker).is_some()) {
        return Err(format!(
            "SKIP cannot be combined with {picker}"
        ));
    }
    let days = match value(BYMONTHDAY) {
        Some(list) => list
            .split(',')
            .map(|day| day.trim().parse::<i8>())
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| format!("{BYMONTHDAY}={list} is not a list of days"))?,
        None => vec![start.day()],
    };
    if days
        .iter()
        .all(|day| (-SHORTEST_MONTH..=SHORTEST_MONTH).contains(day))
    {
        return Ok(None);
    }
    if frequency == YEARLY && value(BYMONTH).is_none() {
        kept.push((
            BYMONTH.to_string(),
            start.month().to_string(),
        ));
    }
    let edges = [
        (
            days.iter().any(|day| *day > SHORTEST_MONTH),
            -1,
        ),
        (
            days.iter().any(|day| *day < -SHORTEST_MONTH),
            1,
        ),
    ];
    let mut asked = days.clone();
    asked.extend(
        edges
            .into_iter()
            .filter_map(|(needed, edge)| needed.then_some(edge)),
    );
    asked.sort_unstable();
    asked.dedup();
    let list = asked
        .iter()
        .map(i8::to_string)
        .collect::<Vec<_>>()
        .join(",");
    kept.retain(|(part, _)| part != BYMONTHDAY);
    kept.push((BYMONTHDAY.to_string(), list));
    Ok(Some(Skip { direction, days }))
}

fn joined(kept: &[(String, String)]) -> String {
    let body = kept
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect::<Vec<_>>()
        .join(";");
    format!("{RRULE}:{body}")
}

impl Skip {
    /// The occurrences `wall`, a wall time rrule produced, stands for: itself when it is a day
    /// the rule asks for, and the moved occurrence of each day its month lacks.
    pub(super) fn place(&self, wall: civil::DateTime) -> Vec<civil::DateTime> {
        let mut placed: Vec<_> = self
            .days
            .iter()
            .filter_map(|day| self.place_day(*day, wall))
            .collect();
        placed.sort_unstable();
        placed.dedup();
        placed
    }

    fn place_day(&self, day: i8, wall: civil::DateTime) -> Option<civil::DateTime> {
        let length = wall.date().days_in_month();
        let resolved = if day > 0 { day } else { length + 1 + day };
        if (1..=length).contains(&resolved) {
            return (resolved == wall.day()).then_some(wall);
        }
        let edge = if day > 0 { Edge::End } else { Edge::Start };
        let edge_day = match edge {
            Edge::End => length,
            Edge::Start => 1,
        };
        if wall.day() != edge_day {
            return None;
        }
        let shift = match (edge, self.direction) {
            (Edge::End, Direction::Backward) | (Edge::Start, Direction::Forward) => 0,
            (Edge::End, Direction::Forward) => 1,
            (Edge::Start, Direction::Backward) => -1,
        };
        wall.checked_add(shift.days()).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wall(text: &str) -> civil::DateTime {
        text.parse().unwrap()
    }

    fn start() -> civil::DateTime {
        wall("2026-01-31T09:00:00")
    }

    #[test]
    fn a_rule_without_rscale_is_left_alone() {
        let rewritten = rewrite(
            "RRULE:FREQ=MONTHLY;BYMONTHDAY=31",
            start(),
        )
        .unwrap();
        assert_eq!(
            rewritten.line,
            "RRULE:FREQ=MONTHLY;BYMONTHDAY=31"
        );
        assert_eq!(rewritten.skip, None);
    }

    #[test]
    fn rscale_and_skip_are_taken_out_and_the_month_end_asked_for() {
        let rewritten = rewrite(
            "RRULE:RSCALE=GREGORIAN;FREQ=MONTHLY;BYMONTHDAY=31,-30;SKIP=BACKWARD",
            start(),
        )
        .unwrap();
        assert_eq!(
            rewritten.line,
            "RRULE:FREQ=MONTHLY;BYMONTHDAY=-30,-1,1,31"
        );
        assert!(rewritten.skip.is_some());
    }

    #[test]
    fn the_day_and_month_of_dtstart_are_made_explicit() {
        let rewritten = rewrite(
            "RRULE:RSCALE=GREGORIAN;FREQ=YEARLY;SKIP=FORWARD",
            wall("2024-02-29T09:00:00"),
        )
        .unwrap();
        assert_eq!(
            rewritten.line,
            "RRULE:FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=-1,29"
        );
    }

    #[test]
    fn days_every_month_has_need_no_skip() {
        let rewritten = rewrite(
            "RRULE:RSCALE=GREGORIAN;FREQ=MONTHLY;BYMONTHDAY=15;SKIP=FORWARD",
            start(),
        )
        .unwrap();
        assert_eq!(
            rewritten.line,
            "RRULE:FREQ=MONTHLY;BYMONTHDAY=15"
        );
        assert_eq!(rewritten.skip, None);
    }

    #[test]
    fn a_missing_day_moves_to_its_month_end_or_the_next_start() {
        let backward = Skip {
            direction: Direction::Backward,
            days: vec![30, 31],
        };
        assert_eq!(
            backward.place(wall("2026-02-28T09:00:00")),
            [wall("2026-02-28T09:00:00")]
        );
        assert_eq!(
            backward.place(wall("2026-04-30T09:00:00")),
            [wall("2026-04-30T09:00:00")]
        );
        assert!(backward.place(wall("2026-03-01T09:00:00")).is_empty());
        let forward = Skip {
            direction: Direction::Forward,
            days: vec![31],
        };
        assert_eq!(
            forward.place(wall("2026-04-30T09:00:00")),
            [wall("2026-05-01T09:00:00")]
        );
        assert_eq!(
            forward.place(wall("2026-05-31T09:00:00")),
            [wall("2026-05-31T09:00:00")]
        );
    }

    #[test]
    fn a_missing_negative_day_moves_from_the_month_start() {
        let backward = Skip {
            direction: Direction::Backward,
            days: vec![-30],
        };
        assert_eq!(
            backward.place(wall("2026-02-01T09:00:00")),
            [wall("2026-01-31T09:00:00")]
        );
        let forward = Skip {
            direction: Direction::Forward,
            days: vec![-30],
        };
        assert_eq!(
            forward.place(wall("2026-02-01T09:00:00")),
            [wall("2026-02-01T09:00:00")]
        );
    }
}

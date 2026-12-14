//! The cron adapter on `croner`: parses cron expressions, five or six fields, and walks their
//! occurrences in a timezone. croner runs on jiff's zoned date-times (its `jiff` feature), the
//! same library as the time adapter, so no conversion through chrono is needed.

use croner::{Cron, parser::CronParser};

use super::time;
use crate::domain::{Recurrence, TimeZone, Timestamp};

/// A parsed cron expression.
#[derive(Debug, Clone)]
pub(crate) struct CronerSchedule {
    cron: Cron,
}

impl CronerSchedule {
    /// Parses `text`; `None` when it is not a cron expression.
    pub(crate) fn parse(text: &str) -> Option<Self> {
        CronParser::new().parse(text).ok().map(|cron| Self { cron })
    }

    fn after(&self, timezone: TimeZone, after: Timestamp) -> impl Iterator<Item = Timestamp> + '_ {
        self.cron
            .iter_after(time::in_zone(after, timezone.zone()))
            .map_while(|occurrence| time::from_jiff(occurrence.timestamp()))
    }
}

impl Recurrence for CronerSchedule {
    fn occurrences(
        &self,
        timezone: TimeZone,
        after: Timestamp,
        until: Timestamp,
    ) -> Vec<Timestamp> {
        self.after(timezone, after)
            .take_while(|occurrence| *occurrence <= until)
            .collect()
    }

    fn previous(
        &self,
        timezone: TimeZone,
        since: Timestamp,
        before: Timestamp,
    ) -> Option<Timestamp> {
        self.cron
            .find_previous_occurrence(
                &time::in_zone(before, timezone.zone()),
                true,
            )
            .ok()
            .and_then(|occurrence| time::from_jiff(occurrence.timestamp()))
            .filter(|occurrence| *occurrence > since)
    }

    fn upcoming(&self, timezone: TimeZone, from: Timestamp, count: usize) -> Vec<Timestamp> {
        self.after(timezone, from).take(count).collect()
    }
}

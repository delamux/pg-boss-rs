use super::{TimeZone, Timestamp};
use crate::Error;

const DEFAULT_COUNT: usize = 5;
const MAX_COUNT: usize = 1000;

/// What [`PgBoss::preview_schedule_with`](crate::PgBoss::preview_schedule_with) lists: `count`
/// occurrences (5 by default, at most 1000) from `from` (now by default), in `timezone` (UTC by
/// default).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PreviewOptions {
    timezone: TimeZone,
    from: Option<Timestamp>,
    count: Option<usize>,
}

impl PreviewOptions {
    /// The time zone the expression is read in.
    #[must_use]
    pub fn timezone(mut self, timezone: TimeZone) -> Self {
        self.timezone = timezone;
        self
    }

    /// Lists occurrences after this instant instead of now.
    #[must_use]
    pub fn from(mut self, from: Timestamp) -> Self {
        self.from = Some(from);
        self
    }

    /// How many occurrences to list, from 1 to 1000.
    #[must_use]
    pub fn count(mut self, count: usize) -> Self {
        self.count = Some(count);
        self
    }

    pub(crate) fn zone(&self) -> TimeZone {
        self.timezone
    }

    pub(crate) fn start(&self) -> Option<Timestamp> {
        self.from
    }

    pub(crate) fn occurrences(&self) -> Result<usize, Error> {
        Some(self.count.unwrap_or(DEFAULT_COUNT))
            .filter(|count| (1..=MAX_COUNT).contains(count))
            .ok_or(Error::InvalidOption {
                option: "count",
                rule: "must be between 1 and 1000",
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lists_five_occurrences_by_default() {
        assert_eq!(
            PreviewOptions::default().occurrences().unwrap(),
            5
        );
    }

    #[test]
    fn lists_between_one_and_a_thousand_occurrences() {
        assert_eq!(
            PreviewOptions::default().count(1000).occurrences().unwrap(),
            1000
        );
        for count in [0, 1001] {
            assert!(matches!(
                PreviewOptions::default().count(count).occurrences(),
                Err(Error::InvalidOption {
                    option: "count",
                    ..
                })
            ));
        }
    }
}

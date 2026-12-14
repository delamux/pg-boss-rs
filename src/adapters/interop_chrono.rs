//! The opt-in `chrono` feature: conversions between [`Timestamp`] and `chrono::DateTime<Utc>`
//! for code that already uses chrono. The crate itself keeps time on jiff.

use chrono::{DateTime, Utc};

use crate::domain::Timestamp;

/// A `chrono` date-time outside the years 1 to 9999.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimestampOutOfRange;

impl std::fmt::Display for TimestampOutOfRange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("date-time outside the range a Timestamp holds")
    }
}

impl std::error::Error for TimestampOutOfRange {}

impl From<Timestamp> for DateTime<Utc> {
    fn from(instant: Timestamp) -> Self {
        DateTime::from_timestamp_micros(instant.as_unix_micros()).unwrap_or_default()
    }
}

impl TryFrom<DateTime<Utc>> for Timestamp {
    type Error = TimestampOutOfRange;

    /// Drops anything below a microsecond.
    fn try_from(instant: DateTime<Utc>) -> Result<Self, Self::Error> {
        Timestamp::from_unix_micros(instant.timestamp_micros()).ok_or(TimestampOutOfRange)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_through_chrono() {
        let instant = Timestamp::from_unix_micros(1_772_442_000_123_456).unwrap();
        let chrono: DateTime<Utc> = instant.into();
        assert_eq!(
            chrono.to_rfc3339(),
            "2026-03-02T09:00:00.123456+00:00"
        );
        assert_eq!(Timestamp::try_from(chrono), Ok(instant));
        assert_eq!(
            Timestamp::try_from(DateTime::<Utc>::MAX_UTC),
            Err(TimestampOutOfRange)
        );
    }
}

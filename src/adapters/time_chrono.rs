//! The time adapter on `chrono` and `chrono-tz`: calendar formatting, parsing and timezones for
//! [`Timestamp`] and [`TimeZone`](crate::TimeZone), and the conversions the other adapters use.

use chrono::{DateTime, NaiveDateTime, SecondsFormat, Utc};
use chrono_tz::Tz;

use crate::domain::Timestamp;

/// The zone representation behind [`crate::TimeZone`].
pub(crate) type Zone = Tz;

/// The UTC zone.
pub(crate) const UTC: Zone = Tz::UTC;

/// How many fractional second digits RFC 3339 output carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fraction {
    /// None, 3 or 6: as many as the value needs.
    Auto,
    /// Exactly 3.
    Millis,
    /// Exactly 6.
    Micros,
}

const WALL_SECONDS: &str = "%Y-%m-%d %H:%M:%S";

/// The instant as a chrono UTC date-time.
pub(crate) fn to_chrono(instant: Timestamp) -> DateTime<Utc> {
    DateTime::from_timestamp_micros(instant.as_unix_micros()).unwrap_or_default()
}

/// The chrono date-time as an instant, when it is in range.
pub(crate) fn from_chrono<Z: chrono::TimeZone>(instant: &DateTime<Z>) -> Option<Timestamp> {
    Timestamp::from_unix_micros(instant.timestamp_micros())
}

/// A wall time read as UTC, as a `timestamp without time zone` column holds it.
pub(crate) fn from_naive_utc(wall: NaiveDateTime) -> Option<Timestamp> {
    from_chrono(&wall.and_utc())
}

pub(crate) fn rfc3339(instant: Timestamp, fraction: Fraction) -> String {
    let format = match fraction {
        Fraction::Auto => SecondsFormat::AutoSi,
        Fraction::Millis => SecondsFormat::Millis,
        Fraction::Micros => SecondsFormat::Micros,
    };
    to_chrono(instant).to_rfc3339_opts(format, true)
}

pub(crate) fn parse_rfc3339(text: &str) -> Option<Timestamp> {
    DateTime::parse_from_rfc3339(text.trim())
        .ok()
        .as_ref()
        .and_then(from_chrono)
}

pub(crate) fn utc_wall_seconds(instant: Timestamp) -> String {
    to_chrono(instant).format(WALL_SECONDS).to_string()
}

pub(crate) fn parse_zone(name: &str) -> Option<Zone> {
    name.parse().ok()
}

pub(crate) fn zone_name(zone: Zone) -> &'static str {
    zone.name()
}

/// The instant in `zone`, for the recurrence adapters.
pub(crate) fn in_zone(instant: Timestamp, zone: Zone) -> DateTime<Tz> {
    to_chrono(instant).with_timezone(&zone)
}

#[cfg(feature = "chrono")]
mod interop {
    use super::*;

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
            to_chrono(instant)
        }
    }

    impl TryFrom<DateTime<Utc>> for Timestamp {
        type Error = TimestampOutOfRange;

        /// Drops anything below a microsecond.
        fn try_from(instant: DateTime<Utc>) -> Result<Self, Self::Error> {
            from_chrono(&instant).ok_or(TimestampOutOfRange)
        }
    }
}

#[cfg(feature = "chrono")]
pub use interop::TimestampOutOfRange;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_through_chrono() {
        let instant = Timestamp::from_unix_micros(1_772_442_000_123_456).unwrap();
        assert_eq!(
            from_chrono(&to_chrono(instant)),
            Some(instant)
        );
        assert_eq!(
            from_naive_utc(to_chrono(instant).naive_utc()),
            Some(instant)
        );
    }

    #[test]
    fn places_an_instant_in_a_zone() {
        let instant: Timestamp = "2026-03-02T08:00:00Z".parse().unwrap();
        let madrid = parse_zone("Europe/Madrid").unwrap();
        assert_eq!(
            in_zone(instant, madrid).to_rfc3339(),
            "2026-03-02T09:00:00+01:00"
        );
    }
}

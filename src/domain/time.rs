//! Time as value objects: [`Timestamp`], a UTC instant, and [`TimeZone`], a validated IANA zone.
//!
//! A timestamp is a count of microseconds since the Unix epoch, the precision PostgreSQL keeps.
//! Calendar work (formatting, parsing, zones) is done by the time adapter, so the library behind
//! it can change without touching these types.

use std::{
    fmt,
    str::FromStr,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

use super::engines::calendar::{self as adapter, Zone};
use crate::Error;

const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_MILLI: i64 = 1_000;

/// An instant in UTC, with microsecond precision, between the years 1 and 9999.
///
/// It reads and writes RFC 3339 (`2026-03-02T09:00:00.250Z`): through [`FromStr`], [`Display`]
/// and serde. With the `chrono` feature it converts to and from `chrono::DateTime<Utc>`.
///
/// [`Display`]: fmt::Display
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Timestamp {
    micros: i64,
}

impl Timestamp {
    /// The Unix epoch, 1970-01-01T00:00:00Z.
    pub const UNIX_EPOCH: Timestamp = Timestamp { micros: 0 };
    /// The earliest timestamp, 0001-01-01T00:00:00Z.
    pub const MIN: Timestamp = Timestamp {
        micros: -62_135_596_800 * MICROS_PER_SECOND,
    };
    /// The latest timestamp, 9999-12-31T23:59:59.999999Z.
    pub const MAX: Timestamp = Timestamp {
        micros: 253_402_300_800 * MICROS_PER_SECOND - 1,
    };

    /// The host's current time.
    pub fn now() -> Self {
        let micros = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|since| i64::try_from(since.as_micros()).unwrap_or(Self::MAX.micros))
            .unwrap_or_else(|before| {
                i64::try_from(before.duration().as_micros())
                    .map(|micros| -micros)
                    .unwrap_or(Self::MIN.micros)
            });
        Self::clamped(micros)
    }

    /// The instant `micros` microseconds after the epoch; `None` outside the supported range.
    pub fn from_unix_micros(micros: i64) -> Option<Self> {
        Some(Self { micros }).filter(|at| (Self::MIN..=Self::MAX).contains(at))
    }

    /// The instant `millis` milliseconds after the epoch; `None` outside the supported range.
    pub fn from_unix_millis(millis: i64) -> Option<Self> {
        millis
            .checked_mul(MICROS_PER_MILLI)
            .and_then(Self::from_unix_micros)
    }

    /// The instant `seconds` seconds after the epoch; `None` outside the supported range.
    pub fn from_unix_seconds(seconds: i64) -> Option<Self> {
        seconds
            .checked_mul(MICROS_PER_SECOND)
            .and_then(Self::from_unix_micros)
    }

    /// Microseconds since the epoch, negative before it.
    pub const fn as_unix_micros(self) -> i64 {
        self.micros
    }

    /// Whole milliseconds since the epoch, rounded down.
    pub const fn as_unix_millis(self) -> i64 {
        self.micros.div_euclid(MICROS_PER_MILLI)
    }

    /// Whole seconds since the epoch, rounded down.
    pub const fn as_unix_seconds(self) -> i64 {
        self.micros.div_euclid(MICROS_PER_SECOND)
    }

    /// `duration` later; `None` past [`Timestamp::MAX`]. Below a microsecond is dropped.
    pub fn checked_add(self, duration: Duration) -> Option<Self> {
        micros_of(duration)
            .and_then(|micros| self.micros.checked_add(micros))
            .and_then(Self::from_unix_micros)
    }

    /// `duration` earlier; `None` before [`Timestamp::MIN`]. Below a microsecond is dropped.
    pub fn checked_sub(self, duration: Duration) -> Option<Self> {
        micros_of(duration)
            .and_then(|micros| self.micros.checked_sub(micros))
            .and_then(Self::from_unix_micros)
    }

    /// `duration` later, or [`Timestamp::MAX`].
    pub fn saturating_add(self, duration: Duration) -> Self {
        self.checked_add(duration).unwrap_or(Self::MAX)
    }

    /// `duration` earlier, or [`Timestamp::MIN`].
    pub fn saturating_sub(self, duration: Duration) -> Self {
        self.checked_sub(duration).unwrap_or(Self::MIN)
    }

    /// How long after `earlier` this is; `None` when it is before `earlier`.
    pub fn duration_since(self, earlier: Timestamp) -> Option<Duration> {
        u64::try_from(self.micros - earlier.micros)
            .ok()
            .map(Duration::from_micros)
    }

    /// Signed microseconds from `other` to this, negative when this is earlier.
    pub(crate) fn micros_since(self, other: Timestamp) -> i64 {
        self.micros - other.micros
    }

    /// Rounded down to a whole multiple of `unit` since the epoch, such as the start of its
    /// minute. Unchanged for a unit under a microsecond.
    pub fn truncated(self, unit: Duration) -> Self {
        micros_of(unit)
            .filter(|unit| *unit > 0)
            .map_or(self, |unit| {
                Self::clamped(self.micros.div_euclid(unit) * unit)
            })
    }

    /// RFC 3339 in UTC, with as many fractional digits as it needs (none, 3 or 6):
    /// `2026-03-02T09:00:00.250Z`.
    pub fn to_rfc3339(self) -> String {
        adapter::rfc3339(self, adapter::Fraction::Auto)
    }

    /// RFC 3339 in UTC with exactly three fractional digits.
    pub(crate) fn to_rfc3339_millis(self) -> String {
        adapter::rfc3339(self, adapter::Fraction::Millis)
    }

    /// RFC 3339 in UTC with exactly six fractional digits.
    pub(crate) fn to_rfc3339_micros(self) -> String {
        adapter::rfc3339(self, adapter::Fraction::Micros)
    }

    /// The UTC wall time to the second, as a `timestamp` column reads: `2026-03-02 09:00:00`.
    pub(crate) fn to_utc_wall_seconds(self) -> String {
        adapter::utc_wall_seconds(self)
    }

    fn clamped(micros: i64) -> Self {
        Self {
            micros: micros.clamp(Self::MIN.micros, Self::MAX.micros),
        }
    }
}

fn micros_of(duration: Duration) -> Option<i64> {
    i64::try_from(duration.as_micros()).ok()
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_rfc3339())
    }
}

impl fmt::Debug for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Timestamp")
            .field(&format_args!("{self}"))
            .finish()
    }
}

/// Text that is not an RFC 3339 timestamp in the supported range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseTimestampError {
    text: String,
}

impl fmt::Display for ParseTimestampError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "not an RFC 3339 timestamp: {}",
            self.text
        )
    }
}

impl std::error::Error for ParseTimestampError {}

impl FromStr for Timestamp {
    type Err = ParseTimestampError;

    /// Reads RFC 3339 with any offset, such as `2026-03-02T10:00:00+01:00`.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        adapter::parse_rfc3339(text).ok_or_else(|| ParseTimestampError {
            text: text.to_string(),
        })
    }
}

impl Serialize for Timestamp {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_rfc3339())
    }
}

impl<'de> Deserialize<'de> for Timestamp {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        text.parse().map_err(de::Error::custom)
    }
}

/// A validated IANA timezone, such as `Europe/Madrid`. Defaults to UTC.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TimeZone(Zone);

impl TimeZone {
    /// Coordinated Universal Time.
    pub const UTC: TimeZone = TimeZone(adapter::UTC);

    /// The zone's IANA name.
    pub fn name(&self) -> &'static str {
        adapter::zone_name(self.0)
    }

    /// The zone the time adapter works with.
    pub(crate) fn zone(self) -> Zone {
        self.0
    }
}

impl Default for TimeZone {
    fn default() -> Self {
        Self::UTC
    }
}

impl fmt::Display for TimeZone {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl FromStr for TimeZone {
    type Err = Error;

    /// Reads an IANA name; [`Error::InvalidTimezone`] for one it does not know.
    fn from_str(name: &str) -> Result<Self, Self::Err> {
        adapter::parse_zone(name)
            .map(TimeZone)
            .ok_or_else(|| Error::InvalidTimezone(name.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn at(text: &str) -> Timestamp {
        text.parse().unwrap()
    }

    #[test]
    fn reads_and_writes_rfc3339() {
        let instant = at("2026-03-02T10:00:00.25+01:00");
        assert_eq!(
            instant.to_string(),
            "2026-03-02T09:00:00.250Z"
        );
        assert_eq!(
            at("2026-03-02T09:00:00Z").to_string(),
            "2026-03-02T09:00:00Z"
        );
        assert_eq!(
            at("2026-03-02T09:00:00.000001Z").to_rfc3339(),
            "2026-03-02T09:00:00.000001Z"
        );
        assert_eq!(
            at("2026-03-02T09:00:00Z").to_rfc3339_millis(),
            "2026-03-02T09:00:00.000Z"
        );
        assert_eq!(
            at("2026-03-02T09:00:00Z").to_rfc3339_micros(),
            "2026-03-02T09:00:00.000000Z"
        );
        assert!("yesterday".parse::<Timestamp>().is_err());
    }

    #[test]
    fn serializes_as_rfc3339_text() {
        let instant = at("2026-03-02T09:00:00.5Z");
        assert_eq!(
            serde_json::to_value(instant).unwrap(),
            json!("2026-03-02T09:00:00.500Z")
        );
        assert_eq!(
            serde_json::from_value::<Timestamp>(json!("2026-03-02T09:00:00.500Z")).unwrap(),
            instant
        );
    }

    #[test]
    fn counts_from_the_epoch() {
        assert_eq!(
            Timestamp::from_unix_seconds(20).unwrap().to_string(),
            "1970-01-01T00:00:20Z"
        );
        let instant = Timestamp::from_unix_millis(-1).unwrap();
        assert_eq!(instant.as_unix_micros(), -1000);
        assert_eq!(instant.as_unix_millis(), -1);
        assert_eq!(instant.as_unix_seconds(), -1);
        assert_eq!(
            Timestamp::from_unix_micros(i64::MAX),
            None
        );
        assert_eq!(
            Timestamp::MIN.to_string(),
            "0001-01-01T00:00:00Z"
        );
        assert_eq!(
            Timestamp::MAX.to_string(),
            "9999-12-31T23:59:59.999999Z"
        );
    }

    #[test]
    fn adds_and_subtracts_durations() {
        let start = at("2026-03-02T09:00:00Z");
        let later = start.checked_add(Duration::from_millis(1500)).unwrap();
        assert_eq!(later, at("2026-03-02T09:00:01.5Z"));
        assert_eq!(
            later.checked_sub(Duration::from_millis(1500)),
            Some(start)
        );
        assert_eq!(
            later.duration_since(start),
            Some(Duration::from_millis(1500))
        );
        assert_eq!(start.duration_since(later), None);
        assert_eq!(
            Timestamp::MAX.checked_add(Duration::from_micros(1)),
            None
        );
        assert_eq!(
            Timestamp::MAX.saturating_add(Duration::from_secs(1)),
            Timestamp::MAX
        );
        assert_eq!(later.micros_since(start), 1_500_000);
    }

    #[test]
    fn truncates_to_a_unit() {
        let minute = Duration::from_secs(60);
        assert_eq!(
            at("2026-03-02T09:00:59.9Z").truncated(minute),
            at("2026-03-02T09:00:00Z")
        );
        assert_eq!(
            at("1969-12-31T23:59:30Z").truncated(minute),
            at("1969-12-31T23:59:00Z")
        );
        assert_eq!(
            at("2026-03-04T05:06:59.9Z").to_utc_wall_seconds(),
            "2026-03-04 05:06:59"
        );
    }

    #[test]
    fn the_host_clock_is_near_the_epoch_plus_its_reading() {
        let read = Timestamp::now();
        assert!(read > at("2026-01-01T00:00:00Z"));
    }

    #[test]
    fn validates_timezones() {
        let madrid: TimeZone = "Europe/Madrid".parse().unwrap();
        assert_eq!(madrid.name(), "Europe/Madrid");
        assert_eq!(madrid.to_string(), "Europe/Madrid");
        assert_eq!(TimeZone::default(), TimeZone::UTC);
        assert_eq!(TimeZone::UTC.name(), "UTC");
        assert!(matches!(
            "Mars/Olympus".parse::<TimeZone>(),
            Err(Error::InvalidTimezone(_))
        ));
    }
}

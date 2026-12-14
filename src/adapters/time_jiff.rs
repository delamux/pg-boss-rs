//! The time adapter on `jiff`: calendar formatting, parsing and timezones for [`Timestamp`] and
//! [`TimeZone`](crate::TimeZone), and the conversions the other adapters use.
//!
//! Zones come from jiff's global database: the system's (`/usr/share/zoneinfo` or `TZDIR`) when
//! there is one, otherwise the copy bundled into the binary (`tzdb-bundle-always`), so a stripped
//! container still knows every IANA name.

use std::{
    collections::HashSet,
    sync::{Mutex, OnceLock, PoisonError},
};

use jiff::{SignedDuration, ZonedDateTime, civil, tz};

use crate::domain::Timestamp;

/// The zone representation behind [`crate::TimeZone`]: its IANA name, interned so the domain type
/// stays `Copy`. The zone's rules are looked up in jiff's database, which caches them.
pub(crate) type Zone = &'static str;

/// The UTC zone.
pub(crate) const UTC: Zone = "UTC";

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
const MICROS_PER_MILLI: i64 = 1_000;
const MICROS_PER_SECOND: i64 = 1_000_000;
const MILLI_DIGITS: usize = 3;
const MICRO_DIGITS: usize = 6;
const SECONDS_PER_MINUTE: i64 = 60;
const SECONDS_PER_HOUR: i64 = 3_600;
const UNIX_EPOCH_WALL: civil::DateTime = civil::date(1970, 1, 1).at(0, 0, 0, 0);

/// The instant as a jiff timestamp. jiff keeps about a day of headroom below year 10000 so any
/// instant fits in any zone; ours runs to the end of 9999, so the last hours saturate there.
pub(crate) fn to_jiff(instant: Timestamp) -> jiff::Timestamp {
    jiff::Timestamp::from_microsecond(instant.as_unix_micros()).unwrap_or(jiff::Timestamp::MAX)
}

/// The jiff timestamp as an instant, when it is in range. Drops anything below a microsecond.
pub(crate) fn from_jiff(instant: jiff::Timestamp) -> Option<Timestamp> {
    Timestamp::from_unix_micros(instant.as_microsecond())
}

/// The UTC wall clock goes through `civil` rather than `jiff::Timestamp`, whose narrower range
/// would cut off the end of year 9999.
fn utc_wall(instant: Timestamp) -> civil::DateTime {
    UNIX_EPOCH_WALL.saturating_add(SignedDuration::from_micros(
        instant.as_unix_micros(),
    ))
}

fn from_utc_wall(wall: civil::DateTime) -> Option<Timestamp> {
    i64::try_from(wall.duration_since(UNIX_EPOCH_WALL).as_micros())
        .ok()
        .and_then(Timestamp::from_unix_micros)
}

pub(crate) fn rfc3339(instant: Timestamp, fraction: Fraction) -> String {
    let digits = match fraction {
        Fraction::Auto => auto_digits(instant.as_unix_micros()),
        Fraction::Millis => MILLI_DIGITS,
        Fraction::Micros => MICRO_DIGITS,
    };
    format!("{:.digits$}Z", utc_wall(instant))
}

/// None, 3 or 6 digits: the fewest of those that show the value exactly.
fn auto_digits(micros: i64) -> usize {
    match (
        micros.rem_euclid(MICROS_PER_SECOND),
        micros.rem_euclid(MICROS_PER_MILLI),
    ) {
        (0, _) => 0,
        (_, 0) => MILLI_DIGITS,
        _ => MICRO_DIGITS,
    }
}

/// Reads RFC 3339: `YYYY-MM-DD`, `T`, `t` or a space, `hh:mm:ss`, an optional fraction, and `Z`,
/// `z` or `±hh:mm`. Digits below a microsecond are dropped.
pub(crate) fn parse_rfc3339(text: &str) -> Option<Timestamp> {
    let (wall, offset) = rfc3339_parts(text.trim())?;
    wall.parse::<civil::DateTime>()
        .ok()
        .and_then(|wall| wall.checked_sub(offset).ok())
        .and_then(from_utc_wall)
}

/// The wall clock, cut to microseconds, and the offset of `text` when it has the RFC 3339 shape.
fn rfc3339_parts(text: &str) -> Option<(String, SignedDuration)> {
    let bytes = text.as_bytes();
    let digits_at = |range: std::ops::Range<usize>| {
        bytes
            .get(range)
            .is_some_and(|part| part.iter().all(u8::is_ascii_digit))
    };
    let byte_is = |at: usize, allowed: &[u8]| bytes.get(at).is_some_and(|b| allowed.contains(b));
    let number_at = |at: usize| {
        text.get(at..at + 2)
            .and_then(|part| part.parse::<i64>().ok())
    };
    let date_time = digits_at(0..4)
        && byte_is(4, b"-")
        && digits_at(5..7)
        && byte_is(7, b"-")
        && digits_at(8..10)
        && byte_is(10, b"Tt ")
        && digits_at(11..13)
        && byte_is(13, b":")
        && digits_at(14..16)
        && byte_is(16, b":")
        && digits_at(17..19);
    let seconds_end = 19;
    let has_fraction = byte_is(seconds_end, b".");
    let fraction_digits = match has_fraction {
        true => bytes[seconds_end + 1..]
            .iter()
            .take_while(|b| b.is_ascii_digit())
            .count(),
        false => 0,
    };
    let fraction_end = match fraction_digits {
        0 => seconds_end,
        digits => seconds_end + 1 + digits,
    };
    let offset_text = text.get(fraction_end..)?;
    let numeric_offset = offset_text.len() == 6
        && byte_is(fraction_end, b"+-")
        && digits_at(fraction_end + 1..fraction_end + 3)
        && byte_is(fraction_end + 3, b":")
        && digits_at(fraction_end + 4..fraction_end + 6);
    let offset_seconds = match (
        matches!(offset_text, "Z" | "z"),
        numeric_offset,
    ) {
        (true, _) => Some(0),
        (false, true) => number_at(fraction_end + 1)
            .zip(number_at(fraction_end + 4))
            .filter(|&(hours, minutes)| hours < 24 && minutes < SECONDS_PER_MINUTE)
            .map(|(hours, minutes)| hours * SECONDS_PER_HOUR + minutes * SECONDS_PER_MINUTE)
            .map(
                |seconds| match byte_is(fraction_end, b"-") {
                    true => -seconds,
                    false => seconds,
                },
            ),
        (false, false) => None,
    };
    let fraction_ok = !has_fraction || fraction_digits > 0;
    let kept_end = match fraction_digits {
        0 => seconds_end,
        digits => seconds_end + 1 + digits.min(MICRO_DIGITS),
    };
    offset_seconds
        .filter(|_| date_time && fraction_ok)
        .map(|seconds| {
            let wall = format!(
                "{}T{}",
                &text[..10],
                &text[11..kept_end]
            );
            (wall, SignedDuration::from_secs(seconds))
        })
}

/// A value PostgreSQL sent as text: a `timestamptz` (with its offset) or a `timestamp` (a wall
/// time, read as UTC).
pub(crate) fn parse_sql_text(text: &str) -> Option<Timestamp> {
    text.parse::<jiff::Timestamp>()
        .ok()
        .or_else(|| {
            text.parse::<civil::DateTime>()
                .ok()
                .and_then(|wall| wall.to_zoned_datetime(tz::TimeZone::UTC).ok())
                .map(|zoned| zoned.timestamp())
        })
        .and_then(from_jiff)
}

pub(crate) fn utc_wall_seconds(instant: Timestamp) -> String {
    utc_wall(instant).strftime(WALL_SECONDS).to_string()
}

/// The zone named exactly `name` (the case counts), as an interned name.
pub(crate) fn parse_zone(name: &str) -> Option<Zone> {
    tz::db()
        .get(name)
        .ok()
        .filter(|zone| zone.iana_name() == Some(name))
        .map(|_| intern(name))
}

pub(crate) fn zone_name(zone: Zone) -> &'static str {
    zone
}

/// The zone's rules, by IANA name; `None` for a name the database does not know.
pub(crate) fn zone_rules(name: &str) -> Option<tz::TimeZone> {
    tz::db().get(name).ok()
}

/// The instant in `zone`, for the recurrence adapters.
pub(crate) fn in_zone(instant: Timestamp, zone: Zone) -> ZonedDateTime {
    to_jiff(instant).to_zoned_datetime(zone_rules(zone).unwrap_or(tz::TimeZone::UTC))
}

/// The one `&'static str` for `name`. Only names the database knows are interned, so the set is
/// bounded by the size of the IANA database.
fn intern(name: &str) -> Zone {
    static NAMES: OnceLock<Mutex<HashSet<Zone>>> = OnceLock::new();
    let mut names = NAMES
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    match names.get(name) {
        Some(interned) => interned,
        None => {
            let leaked: Zone = Box::leak(name.to_owned().into_boxed_str());
            names.insert(leaked);
            leaked
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(text: &str) -> Timestamp {
        parse_rfc3339(text).unwrap()
    }

    #[test]
    fn round_trips_through_jiff() {
        let instant = Timestamp::from_unix_micros(1_772_442_000_123_456).unwrap();
        assert_eq!(
            from_jiff(to_jiff(instant)),
            Some(instant)
        );
        assert_eq!(
            from_jiff(to_jiff(Timestamp::MIN)),
            Some(Timestamp::MIN)
        );
    }

    #[test]
    fn saturates_past_the_range_jiff_can_place_in_a_zone() {
        assert_eq!(
            to_jiff(Timestamp::MAX),
            jiff::Timestamp::MAX
        );
    }

    #[test]
    fn formats_the_whole_range() {
        assert_eq!(
            rfc3339(Timestamp::MAX, Fraction::Auto),
            "9999-12-31T23:59:59.999999Z"
        );
        assert_eq!(
            rfc3339(Timestamp::MIN, Fraction::Auto),
            "0001-01-01T00:00:00Z"
        );
        assert_eq!(
            utc_wall_seconds(Timestamp::MAX),
            "9999-12-31 23:59:59"
        );
    }

    #[test]
    fn reads_the_whole_range() {
        assert_eq!(
            parse_rfc3339("9999-12-31T23:59:59.999999Z"),
            Some(Timestamp::MAX)
        );
        assert_eq!(
            parse_rfc3339("9999-12-31T23:59:59.999999-01:00"),
            None
        );
        assert_eq!(
            parse_rfc3339("0001-01-01T00:30:00+01:00"),
            None
        );
    }

    #[test]
    fn prints_as_many_fraction_digits_as_needed() {
        assert_eq!(
            rfc3339(
                at("2026-03-02T09:00:00Z"),
                Fraction::Auto
            ),
            "2026-03-02T09:00:00Z"
        );
        assert_eq!(
            rfc3339(
                at("2026-03-02T09:00:00.25Z"),
                Fraction::Auto
            ),
            "2026-03-02T09:00:00.250Z"
        );
        assert_eq!(
            rfc3339(
                at("2026-03-02T09:00:00.0001Z"),
                Fraction::Auto
            ),
            "2026-03-02T09:00:00.000100Z"
        );
        assert_eq!(
            rfc3339(
                at("1969-12-31T23:59:59.5Z"),
                Fraction::Auto
            ),
            "1969-12-31T23:59:59.500Z"
        );
        assert_eq!(
            rfc3339(
                at("0001-01-01T00:00:00Z"),
                Fraction::Millis
            ),
            "0001-01-01T00:00:00.000Z"
        );
    }

    #[test]
    fn reads_only_rfc3339() {
        assert_eq!(
            parse_rfc3339(" 2026-03-02t10:00:00.123456789123+01:00 "),
            Some(at("2026-03-02T09:00:00.123456Z"))
        );
        assert_eq!(
            parse_rfc3339("2026-03-02 09:00:00z"),
            Some(at("2026-03-02T09:00:00Z"))
        );
        for refused in [
            "2026-03-02T09:00Z",
            "2026-03-02T09:00:00",
            "2026-03-02T09:00:00+01",
            "2026-03-02T09:00:00+0100",
            "2026-03-02T09:00:00.Z",
            "2026-03-02T09:00:00Z[Europe/Madrid]",
            "20260302T090000Z",
            "0000-12-31T23:59:59Z",
            "yesterday",
        ] {
            assert_eq!(
                parse_rfc3339(refused),
                None,
                "{refused}"
            );
        }
    }

    #[test]
    fn reads_postgres_text_values() {
        assert_eq!(
            parse_sql_text("2026-03-02 10:00:00.25+01"),
            Some(at("2026-03-02T09:00:00.25Z"))
        );
        assert_eq!(
            parse_sql_text("2026-03-02 09:00:00.25"),
            Some(at("2026-03-02T09:00:00.25Z"))
        );
        assert_eq!(parse_sql_text("infinity"), None);
    }

    #[test]
    fn validates_zone_names_exactly() {
        assert_eq!(
            parse_zone("Europe/Madrid"),
            Some("Europe/Madrid")
        );
        assert_eq!(parse_zone("UTC"), Some(UTC));
        assert_eq!(parse_zone("europe/madrid"), None);
        assert_eq!(parse_zone("Mars/Olympus"), None);
        assert_eq!(parse_zone(""), None);
        let first = parse_zone("America/New_York").unwrap();
        let second = parse_zone("America/New_York").unwrap();
        assert!(std::ptr::eq(first, second));
    }

    #[test]
    fn places_an_instant_in_a_zone() {
        let instant = at("2026-03-02T08:00:00Z");
        let madrid = parse_zone("Europe/Madrid").unwrap();
        assert_eq!(
            in_zone(instant, madrid).to_string(),
            "2026-03-02T09:00:00+01:00[Europe/Madrid]"
        );
    }
}

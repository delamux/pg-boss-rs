//! Entry points for the fuzz targets in `fuzz/`. Compiled only under `--cfg fuzzing`, which
//! `cargo fuzz` sets, so it is never part of the public API.

use std::{str::FromStr, time::Duration};

use crate::{
    QueueName, QueueOptions, ScheduleOptions, SchemaName, SendOptions, TimeZone, Timestamp,
    WorkOptions,
    domain::{Recurrence, ScheduleExpression},
};

/// The zones a fuzzed schedule is read in, picked by a byte of the input.
const ZONES: [&str; 4] = [
    "UTC",
    "Europe/Madrid",
    "Australia/Lord_Howe",
    "America/Santiago",
];

/// Parses `text` as a schedule expression (cron or a recurrence rule, the way `schedule()` tells
/// them apart) and walks its occurrences, checking they come in order after the start.
pub fn schedule(text: &str, zone: u8, start_seconds: i64) {
    let timezone: TimeZone = ZONES[usize::from(zone) % ZONES.len()].parse().unwrap();
    let from = Timestamp::from_unix_seconds(start_seconds.rem_euclid(4_000_000_000))
        .unwrap_or(Timestamp::UNIX_EPOCH);
    let Ok(expression) = ScheduleExpression::parse(text, timezone) else {
        return;
    };
    let upcoming = expression.upcoming(timezone, from, 4);
    assert!(
        upcoming.iter().all(|at| *at > from),
        "{text}: {upcoming:?}"
    );
    assert!(
        upcoming.windows(2).all(|pair| pair[0] < pair[1]),
        "{text}: {upcoming:?}"
    );
    let until = from.saturating_add(Duration::from_secs(120));
    let window = expression.occurrences(timezone, from, until);
    assert!(
        window.iter().all(|at| *at > from && *at <= until),
        "{text}: {window:?}"
    );
    let _ = expression.previous(timezone, Timestamp::MIN, from);
}

/// Parses `text` as a timestamp and, when it is one, checks the round trip through its display.
pub fn timestamp(text: &str) {
    if let Ok(instant) = Timestamp::from_str(text) {
        assert_eq!(
            instant.to_string().parse::<Timestamp>(),
            Ok(instant),
            "{text}"
        );
    }
    let _ = text.parse::<TimeZone>();
}

/// Feeds `text` and the numbers to the names and the options builders.
pub fn options(text: &str, numbers: [u64; 4]) {
    let [a, b, c, d] = numbers;
    let duration = |n: u64| Duration::from_millis(n);
    let _ = QueueName::try_from(text);
    let _ = SchemaName::try_from(text);
    let _ = QueueOptions::builder()
        .dead_letter(text)
        .expire_in(duration(a))
        .retention(duration(b))
        .heartbeat(duration(c))
        .retry_delay(duration(d))
        .warning_queue_size(u32::try_from(a % 10).unwrap_or(0))
        .build();
    let _ = SendOptions::builder()
        .dead_letter(text)
        .singleton_key(text)
        .singleton(duration(a))
        .expire_in(duration(b))
        .build();
    let _ = WorkOptions::builder()
        .polling_interval(duration(a))
        .notify_polling_interval(duration(b))
        .batch_size(u32::try_from(c % 1000).unwrap_or(0))
        .transaction_timeout(duration(d))
        .build();
    let _ = ScheduleOptions::builder().key(text).build();
}

//! Property tests for the domain parsers and builders: cron, recurrence rules, timestamps,
//! timezones, ids, names, the enums read from text, and the options builders.
//!
//! They sit inside the crate so they reach the `Recurrence` port the schedules use. The fuzz
//! targets in `fuzz/` drive the same parsers with unstructured bytes.

use std::{collections::BTreeMap, str::FromStr, time::Duration};

use proptest::prelude::*;

use super::{
    Backoff, BamStatus, CronExpression, GroupConcurrency, InstanceId, JobId, JobState,
    MissedPolicy, QueueName, QueueOptions, QueuePolicy, RateLimit, Recurrence, RecurrenceRule,
    ScheduleOptions, SchedulePrecision, SchemaName, SendOptions, TimeZone, Timestamp,
    UpdateQueueOptions, WorkOptions, schedule::ScheduleExpression,
};
use crate::Error;

/// Zones with DST gaps and folds, half-hour shifts and none at all.
const ZONES: [&str; 8] = [
    "UTC",
    "Europe/Madrid",
    "America/New_York",
    "Australia/Lord_Howe",
    "Asia/Kathmandu",
    "America/Santiago",
    "Pacific/Chatham",
    "Africa/Casablanca",
];

/// The largest duration the queue options accept, in seconds (`i32::MAX`).
const MAX_SECONDS: u64 = i32::MAX as u64;

fn zone() -> impl Strategy<Value = TimeZone> {
    proptest::sample::select(ZONES.as_slice()).prop_map(|name| name.parse().unwrap())
}

/// Any instant the type supports.
fn timestamp() -> impl Strategy<Value = Timestamp> {
    (Timestamp::MIN.as_unix_micros()..=Timestamp::MAX.as_unix_micros())
        .prop_map(|micros| Timestamp::from_unix_micros(micros).unwrap())
}

/// An instant between 1990 and 2090, where schedules start from.
fn recent_timestamp() -> impl Strategy<Value = Timestamp> {
    (
        631_152_000i64..3_786_825_600i64,
        0i64..1_000_000,
    )
        .prop_map(|(seconds, micros)| {
            Timestamp::from_unix_micros(seconds * 1_000_000 + micros).unwrap()
        })
}

/// One cron field over `min..=max`: a wildcard, a value, a step, a range or a list.
fn cron_field(min: u32, max: u32) -> BoxedStrategy<String> {
    prop_oneof![
        Just("*".to_string()),
        (min..=max).prop_map(|value| value.to_string()),
        (1..=max.max(1)).prop_map(|step| format!("*/{step}")),
        (min..=max, min..=max).prop_map(|(a, b)| format!("{}-{}", a.min(b), a.max(b))),
        (min..=max, min..=max).prop_map(|(a, b)| format!("{a},{b}")),
    ]
    .boxed()
}

/// A valid cron expression, five fields or six with seconds. Days of the month stop at 28 so
/// every expression has occurrences.
fn cron_expression() -> impl Strategy<Value = String> {
    (
        proptest::option::of(cron_field(0, 59)),
        cron_field(0, 59),
        cron_field(0, 23),
        cron_field(1, 28),
        cron_field(1, 12),
        cron_field(0, 6),
    )
        .prop_map(
            |(seconds, minute, hour, day, month, weekday)| {
                seconds
                    .into_iter()
                    .chain([minute, hour, day, month, weekday])
                    .collect::<Vec<_>>()
                    .join(" ")
            },
        )
}

/// Text built from the characters cron and recurrence rules use, so arbitrary inputs reach deep
/// into the parsers instead of failing on the first character.
fn schedule_like_text() -> impl Strategy<Value = String> {
    prop_oneof![
        "[0-9*/,\\- LW#?A-Za-z]{0,40}",
        "(DTSTART[:;][0-9TZ]{0,20}\n)?(RRULE:)?FREQ=[A-Z]{0,8}(;[A-Z]{2,8}=[0-9A-Z,+\\-]{0,10}){0,4}",
        ".{0,60}",
    ]
}

/// A valid recurrence rule with a DTSTART.
fn recurrence_rule() -> impl Strategy<Value = String> {
    (
        proptest::sample::select(["MINUTELY", "HOURLY", "DAILY", "WEEKLY", "MONTHLY"].as_slice()),
        1u32..=10,
        proptest::option::of(0u32..=23),
        proptest::option::of(0u32..=59),
        2000u32..2080,
        1u32..=12,
        1u32..=28,
    )
        .prop_map(|(freq, interval, hour, minute, year, month, day)| {
            let by_hour = hour.map(|h| format!(";BYHOUR={h}")).unwrap_or_default();
            let by_minute = minute.map(|m| format!(";BYMINUTE={m}")).unwrap_or_default();
            format!(
                "DTSTART:{year:04}{month:02}{day:02}T090000Z\nRRULE:FREQ={freq};INTERVAL={interval}{by_hour}{by_minute}"
            )
        })
}

fn strictly_increasing(instants: &[Timestamp]) -> bool {
    instants.windows(2).all(|pair| pair[0] < pair[1])
}

fn is_invalid_option(result: Result<impl Sized, Error>, expected: &str) -> bool {
    matches!(result, Err(Error::InvalidOption { option, .. }) if option == expected)
}

// 256 cases each by default; set `PROPTEST_CASES` to run more.
proptest! {
    // Parsing never panics.

    #[test]
    fn parsing_text_never_panics(text in prop_oneof![".*", schedule_like_text()]) {
        let _ = CronExpression::try_from(text.as_str());
        let _ = RecurrenceRule::parse(&text, TimeZone::UTC);
        let _ = text.parse::<Timestamp>();
        let _ = text.parse::<TimeZone>();
        let _ = text.parse::<JobId>();
        let _ = text.parse::<InstanceId>();
        let _ = text.parse::<JobState>();
        let _ = text.parse::<QueuePolicy>();
        let _ = text.parse::<MissedPolicy>();
        let _ = text.parse::<SchedulePrecision>();
        let _ = text.parse::<BamStatus>();
        let _ = QueueName::try_from(text.as_str());
        let _ = SchemaName::try_from(text.as_str());
        let _ = ScheduleOptions::builder().key(text.as_str()).build();
        let _ = SendOptions::builder().dead_letter(text.as_str()).build();
    }

    #[test]
    fn walking_any_parsed_schedule_never_panics(
        text in schedule_like_text(),
        timezone in zone(),
        from in recent_timestamp(),
    ) {
        if let Ok(expression) = ScheduleExpression::parse(&text, timezone) {
            let upcoming = expression.upcoming(timezone, from, 3);
            let until = from.saturating_add(Duration::from_secs(600));
            let _ = expression.occurrences(timezone, from, until);
            let _ = expression.previous(timezone, Timestamp::MIN, from);
            prop_assert!(strictly_increasing(&upcoming));
        }
    }

    // Round trips through the text form.

    #[test]
    fn timestamps_round_trip_through_rfc3339(instant in timestamp()) {
        prop_assert_eq!(instant.to_string().parse::<Timestamp>(), Ok(instant));
        prop_assert_eq!(instant.to_rfc3339_micros().parse::<Timestamp>(), Ok(instant));
        prop_assert_eq!(
            instant.to_rfc3339_millis().parse::<Timestamp>(),
            Ok(instant.truncated(Duration::from_millis(1)))
        );
        let json = serde_json::to_value(instant).unwrap();
        prop_assert_eq!(serde_json::from_value::<Timestamp>(json).unwrap(), instant);
    }

    #[test]
    fn a_parsed_timestamp_displays_to_text_that_parses_to_itself(
        text in "[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt ][0-9]{2}:[0-9]{2}:[0-9]{2}(\\.[0-9]{1,9})?(Z|z|[+\\-][0-9]{2}:[0-9]{2})",
    ) {
        if let Ok(instant) = text.parse::<Timestamp>() {
            prop_assert_eq!(instant.to_string().parse::<Timestamp>(), Ok(instant));
        }
    }

    #[test]
    fn ids_round_trip_through_text(bits in any::<u128>()) {
        let id: JobId = format!("{bits:032x}").parse().unwrap();
        prop_assert_eq!(id.to_string().parse::<JobId>(), Ok(id));
        let upper = id.to_string().to_uppercase();
        prop_assert_eq!(upper.parse::<JobId>(), Ok(id));
    }

    #[test]
    fn timezones_round_trip_through_their_name(timezone in zone()) {
        prop_assert_eq!(timezone.to_string().parse::<TimeZone>().unwrap(), timezone);
    }

    #[test]
    fn names_round_trip_through_text(
        queue in "[A-Za-z0-9_./\\-]{1,40}",
        schema in "[a-z_][a-z0-9_]{0,49}",
    ) {
        let queue_name = QueueName::try_from(queue.as_str()).unwrap();
        prop_assert_eq!(QueueName::try_from(queue_name.to_string()).unwrap(), queue_name);
        let schema_name = SchemaName::try_from(schema.as_str()).unwrap();
        prop_assert_eq!(SchemaName::try_from(schema_name.to_string()).unwrap(), schema_name);
    }

    #[test]
    fn cron_expressions_round_trip_through_their_text(text in cron_expression()) {
        let cron = CronExpression::try_from(text.as_str()).unwrap();
        prop_assert_eq!(CronExpression::try_from(cron.as_str()).unwrap(), cron);
        let padded = format!("  {text}\t");
        let trimmed = CronExpression::try_from(padded.as_str()).unwrap();
        prop_assert_eq!(trimmed.as_str(), text.as_str());
    }

    // Occurrences.

    #[test]
    fn valid_cron_yields_ordered_occurrences_after_the_start(
        text in cron_expression(),
        timezone in zone(),
        from in recent_timestamp(),
    ) {
        let cron = CronExpression::try_from(text.as_str()).unwrap();
        let upcoming = cron.upcoming(timezone, from, 5);
        prop_assert!(!upcoming.is_empty(), "{text} has no occurrence after {from} in {timezone}");
        prop_assert!(upcoming[0] > from);
        prop_assert!(strictly_increasing(&upcoming), "{text} in {timezone}: {upcoming:?}");

        let until = from.saturating_add(Duration::from_secs(1800));
        let window = cron.occurrences(timezone, from, until);
        prop_assert!(strictly_increasing(&window));
        prop_assert!(window.iter().all(|at| *at > from && *at <= until));
        prop_assert!(upcoming.iter().filter(|at| **at <= until).all(|at| window.contains(at)));

        if let Some(previous) = cron.previous(timezone, Timestamp::MIN, from) {
            prop_assert!(previous <= from);
        }
    }

    #[test]
    fn valid_rules_yield_ordered_occurrences_after_the_start(
        text in recurrence_rule(),
        timezone in zone(),
        from in recent_timestamp(),
    ) {
        let rule = RecurrenceRule::parse(&text, timezone).unwrap();
        let upcoming = rule.upcoming(timezone, from, 5);
        prop_assert!(upcoming.iter().all(|at| *at > from));
        prop_assert!(strictly_increasing(&upcoming), "{text}: {upcoming:?}");
        let until = from.saturating_add(Duration::from_secs(86_400));
        let window = rule.occurrences(timezone, from, until);
        prop_assert!(strictly_increasing(&window));
        prop_assert!(window.iter().all(|at| *at > from && *at <= until));
    }

    #[test]
    fn enums_round_trip_through_their_text(index in 0usize..6) {
        let state = JobState::ALL[index % JobState::ALL.len()];
        prop_assert_eq!(state.as_str().parse::<JobState>().unwrap(), state);
        let policy = QueuePolicy::ALL[index % QueuePolicy::ALL.len()];
        prop_assert_eq!(policy.as_str().parse::<QueuePolicy>().unwrap(), policy);
        let missed = MissedPolicy::ALL[index % MissedPolicy::ALL.len()];
        prop_assert_eq!(MissedPolicy::from_str(missed.as_str()).unwrap(), missed);
        let precision = SchedulePrecision::ALL[index % SchedulePrecision::ALL.len()];
        prop_assert_eq!(SchedulePrecision::from_str(precision.as_str()).unwrap(), precision);
        let status = BamStatus::ALL[index % BamStatus::ALL.len()];
        prop_assert_eq!(status.as_str().parse::<BamStatus>().unwrap(), status);
    }

    // Builders reject what the docs say they reject, and accept the rest.

    #[test]
    fn queue_options_enforce_their_minimums(millis in 0u64..20_000) {
        let duration = Duration::from_millis(millis);
        let expire = QueueOptions::builder().expire_in(duration).build();
        prop_assert_eq!(expire.is_ok(), millis >= 1_000);
        let retention = QueueOptions::builder().retention(duration).build();
        prop_assert_eq!(retention.is_ok(), millis >= 1_000);
        let heartbeat = QueueOptions::builder().heartbeat(duration).build();
        prop_assert_eq!(heartbeat.is_ok(), millis >= 10_000);
        if millis < 10_000 {
            prop_assert!(is_invalid_option(heartbeat, "heartbeat"));
            prop_assert!(is_invalid_option(
                UpdateQueueOptions::builder().heartbeat(duration).build(),
                "heartbeat"
            ));
        }
        if millis < 1_000 {
            prop_assert!(is_invalid_option(expire, "expire_in"));
            prop_assert!(is_invalid_option(SendOptions::builder().expire_in(duration).build(), "expire_in"));
        }
    }

    #[test]
    fn queue_options_reject_durations_past_i32_seconds(extra in 1u64..1_000_000) {
        let too_long = Duration::from_secs(MAX_SECONDS + extra);
        let fits = Duration::from_secs(MAX_SECONDS);
        prop_assert!(is_invalid_option(QueueOptions::builder().retry_delay(too_long).build(), "retry_delay"));
        prop_assert!(is_invalid_option(QueueOptions::builder().delete_after(too_long).build(), "delete_after"));
        prop_assert!(is_invalid_option(QueueOptions::builder().expire_in(too_long).build(), "expire_in"));
        let backoff = Backoff::Exponential { max_delay: Some(too_long) };
        prop_assert!(is_invalid_option(QueueOptions::builder().backoff(backoff).build(), "backoff"));
        prop_assert!(QueueOptions::builder().retry_delay(fits).delete_after(fits).build().is_ok());
    }

    #[test]
    fn warning_queue_size_must_be_positive(size in 0u32..1_000) {
        prop_assert_eq!(QueueOptions::builder().warning_queue_size(size).build().is_ok(), size >= 1);
    }

    #[test]
    fn send_options_need_a_singleton_slot_of_a_second(millis in 0u64..5_000, next in any::<bool>()) {
        let slot = Duration::from_millis(millis);
        let builder = SendOptions::builder();
        let builder = match next {
            true => builder.singleton_next_slot(slot),
            false => builder.singleton(slot),
        };
        let result = builder.build();
        prop_assert_eq!(result.is_ok(), millis >= 1_000);
        if millis < 1_000 {
            prop_assert!(is_invalid_option(result, "singleton"));
        }
    }

    #[test]
    fn work_options_enforce_their_ranges(
        polling_millis in 0u64..5_000,
        notify_millis in 0u64..10_000,
        batch_size in 0u32..10,
        local_concurrency in 0u32..10,
        ready in 0u32..10,
        refresh_millis in 0u64..10,
        timeout_extra in 0u64..10,
    ) {
        let polling = Duration::from_millis(polling_millis);
        prop_assert_eq!(
            WorkOptions::builder().polling_interval(polling).build().is_ok(),
            polling_millis >= 500
        );
        let notify = Duration::from_millis(notify_millis);
        let with_notify = WorkOptions::builder()
            .polling_interval(Duration::from_millis(500))
            .notify_polling_interval(notify)
            .build();
        prop_assert_eq!(with_notify.is_ok(), notify_millis >= 500);
        prop_assert_eq!(WorkOptions::builder().batch_size(batch_size).build().is_ok(), batch_size >= 1);
        prop_assert_eq!(
            WorkOptions::builder().local_concurrency(local_concurrency).build().is_ok(),
            local_concurrency >= 1
        );
        prop_assert_eq!(
            WorkOptions::builder().burst_when_ready_exceeds(ready).build().is_ok(),
            ready >= 1
        );
        prop_assert_eq!(
            WorkOptions::builder().heartbeat_refresh(Duration::from_millis(refresh_millis)).build().is_ok(),
            refresh_millis > 0
        );
        let timeout = Duration::from_secs(2_147_483 + timeout_extra);
        prop_assert_eq!(
            WorkOptions::builder().transaction_timeout(timeout).build().is_ok(),
            timeout_extra == 0
        );
    }

    #[test]
    fn priority_bounds_must_be_ordered(min in -100i32..100, max in -100i32..100) {
        let result = WorkOptions::builder().min_priority(min).max_priority(max).build();
        prop_assert_eq!(result.is_ok(), min <= max);
    }

    #[test]
    fn limits_must_be_at_least_one(jobs in 0u32..5, per_millis in 0u64..5, default in 0u32..5, tier in 0u32..5) {
        prop_assert_eq!(
            RateLimit::new(jobs, Duration::from_millis(per_millis)).is_ok(),
            jobs >= 1 && per_millis > 0
        );
        let tiers = BTreeMap::from([("gold".to_string(), tier)]);
        prop_assert_eq!(GroupConcurrency::with_tiers(default, tiers).is_ok(), default >= 1 && tier >= 1);
    }

    #[test]
    fn schedule_keys_take_object_name_characters(key in ".{0,20}") {
        let allowed = key
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || ['_', '.', '-', '/'].contains(&c));
        prop_assert_eq!(ScheduleOptions::builder().key(key.as_str()).build().is_ok(), allowed);
    }

    #[test]
    fn second_precision_refuses_the_next_slot(seconds in 1u64..120) {
        let send = SendOptions::builder()
            .singleton_next_slot(Duration::from_secs(seconds))
            .build()
            .unwrap();
        let options = ScheduleOptions::builder()
            .precision(SchedulePrecision::Second)
            .send_options(send.clone())
            .build();
        prop_assert!(is_invalid_option(options, "singleton_next_slot"));
        prop_assert!(ScheduleOptions::builder().send_options(send).build().is_ok());
    }

    #[test]
    fn queue_names_take_object_name_characters(name in ".{0,20}") {
        let allowed = !name.is_empty()
            && name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || ['_', '.', '-', '/'].contains(&c));
        prop_assert_eq!(QueueName::try_from(name.as_str()).is_ok(), allowed);
    }
}

//! The JSON payloads pg-boss reads job and queue options from: one camelCase key per setting,
//! left out when the setting is not given.

use std::time::Duration;

use serde_json::{Map, Value, json};

use crate::domain::{Patch, QueueSettings, StartAfter};

/// A payload key with its value, `None` when the setting is not given.
pub(crate) type Field = (&'static str, Option<Value>);

pub(crate) fn object(fields: impl IntoIterator<Item = Field>) -> Map<String, Value> {
    fields
        .into_iter()
        .filter_map(|(key, value)| value.map(|present| (key.to_string(), present)))
        .collect()
}

pub(crate) fn seconds(duration: Option<Duration>) -> Option<Value> {
    duration.map(|value| json!(value.as_secs()))
}

/// An instant as RFC 3339, or a delay as an interval the database adds to its own clock.
pub(crate) fn start_after(start: Option<StartAfter>) -> Option<Value> {
    start.map(|start| match start {
        StartAfter::At(instant) => json!(instant.to_rfc3339_micros()),
        StartAfter::Delay(delay) => json!(format!(
            "{} milliseconds",
            delay.as_millis()
        )),
    })
}

/// A change to an optional setting: left out to keep it, `null` to clear it.
pub(crate) fn patched(patch: Patch<Value>) -> Option<Value> {
    match patch {
        Patch::Keep => None,
        Patch::Set(value) => Some(value),
        Patch::Clear => Some(Value::Null),
    }
}

/// The retry and lifetime settings jobs and queues share. An exponential backoff without a max
/// delay writes `retryDelayMax: null`, which clears one set before.
pub(crate) fn settings_fields(settings: &QueueSettings) -> [Field; 7] {
    [
        (
            "retryLimit",
            settings.retry_limit.map(|limit| json!(limit)),
        ),
        (
            "retryDelay",
            seconds(settings.retry_delay),
        ),
        (
            "retryBackoff",
            settings
                .backoff
                .map(|backoff| json!(backoff.is_exponential())),
        ),
        (
            "retryDelayMax",
            settings.backoff.map(|backoff| {
                backoff
                    .max_delay()
                    .map_or(Value::Null, |max| json!(max.as_secs()))
            }),
        ),
        (
            "expireInSeconds",
            seconds(settings.expire_in),
        ),
        (
            "deleteAfterSeconds",
            seconds(settings.delete_after),
        ),
        (
            "retentionSeconds",
            seconds(settings.retention),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::json;

    use super::*;
    use crate::domain::{Backoff, QueueSettings, StartAfter, Timestamp};

    #[test]
    fn an_object_keeps_only_the_fields_given() {
        let payload = object([("a", Some(json!(1))), ("b", None)]);
        assert_eq!(Value::from(payload), json!({"a": 1}));
    }

    #[test]
    fn settings_are_written_in_seconds() {
        let settings = QueueSettings {
            retry_limit: Some(3),
            retry_delay: Some(Duration::from_secs(5)),
            backoff: Some(Backoff::Exponential {
                max_delay: Some(Duration::from_secs(60)),
            }),
            expire_in: Some(Duration::from_secs(90)),
            ..QueueSettings::default()
        };
        assert_eq!(
            Value::from(object(settings_fields(&settings))),
            json!({
                "retryLimit": 3,
                "retryDelay": 5,
                "retryBackoff": true,
                "retryDelayMax": 60,
                "expireInSeconds": 90,
            })
        );
    }

    #[test]
    fn a_backoff_without_a_max_delay_clears_it() {
        let settings = QueueSettings {
            backoff: Some(Backoff::Exponential { max_delay: None }),
            ..QueueSettings::default()
        };
        assert_eq!(
            Value::from(object(settings_fields(&settings))),
            json!({"retryBackoff": true, "retryDelayMax": null})
        );
    }

    #[test]
    fn a_start_is_an_instant_or_a_delay_the_database_adds() {
        assert_eq!(
            start_after(Some(StartAfter::Delay(
                Duration::from_millis(1500)
            ))),
            Some(json!("1500 milliseconds"))
        );
        assert_eq!(
            start_after(Some(StartAfter::At(
                Timestamp::UNIX_EPOCH
            ))),
            Some(json!("1970-01-01T00:00:00.000000Z"))
        );
    }
}

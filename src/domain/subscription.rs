use chrono::{DateTime, Utc};

use super::QueueName;
use crate::Error;

/// Name of an event that jobs are published to.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EventName(String);

impl EventName {
    /// The name as text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<&str> for EventName {
    type Error = Error;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Some(value)
            .filter(|event| !event.trim().is_empty())
            .map(|event| Self(event.to_string()))
            .ok_or(Error::InvalidOption {
                option: "event",
                rule: "must not be empty",
            })
    }
}

impl std::fmt::Display for EventName {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// A queue that receives a copy of every job published to an event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subscription {
    pub(crate) event: EventName,
    pub(crate) name: QueueName,
    pub(crate) created_on: DateTime<Utc>,
    pub(crate) updated_on: DateTime<Utc>,
}

impl Subscription {
    /// The event.
    pub fn event(&self) -> &EventName {
        &self.event
    }

    /// The subscribed queue.
    pub fn name(&self) -> &QueueName {
        &self.name
    }

    /// When the queue first subscribed.
    pub fn created_on(&self) -> DateTime<Utc> {
        self.created_on
    }

    /// When the subscription was last renewed.
    pub fn updated_on(&self) -> DateTime<Utc> {
        self.updated_on
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_any_non_blank_event() {
        assert_eq!(
            EventName::try_from("user.created").unwrap().as_str(),
            "user.created"
        );
    }

    #[test]
    fn rejects_a_blank_event() {
        assert!(matches!(
            EventName::try_from("  "),
            Err(Error::InvalidOption {
                option: "event",
                ..
            })
        ));
    }
}

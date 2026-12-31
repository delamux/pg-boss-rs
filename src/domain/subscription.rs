use super::{QueueName, Timestamp};
use crate::Error;
use std::str::FromStr;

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
        value.parse()
    }
}

impl FromStr for EventName {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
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
    pub(crate) created_on: Timestamp,
    pub(crate) updated_on: Timestamp,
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
    pub fn created_on(&self) -> Timestamp {
        self.created_on
    }

    /// When the subscription was last renewed.
    pub fn updated_on(&self) -> Timestamp {
        self.updated_on
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_an_event_name_from_a_str() {
        assert_eq!(
            "signups".parse::<EventName>().unwrap().as_str(),
            "signups"
        );
        assert!(matches!(
            " ".parse::<EventName>(),
            Err(Error::InvalidOption {
                option: "event",
                ..
            })
        ));
    }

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

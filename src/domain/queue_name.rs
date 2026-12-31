use std::{fmt, str::FromStr};

use crate::Error;

const ALLOWED_SYMBOLS: [char; 4] = ['_', '.', '-', '/'];

/// Name of a queue. Must not be empty and may only contain ASCII letters, digits, `_`, `.`, `-` and `/`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct QueueName(String);

impl QueueName {
    /// The name as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<&str> for QueueName {
    type Error = Error;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        value.parse()
    }
}

impl FromStr for QueueName {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Some(value)
            .filter(|candidate| !candidate.is_empty() && candidate.chars().all(is_allowed))
            .map(|valid| Self(valid.to_string()))
            .ok_or_else(|| Error::InvalidQueueName(value.to_string()))
    }
}

impl TryFrom<String> for QueueName {
    type Error = Error;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::try_from(value.as_str())
    }
}

impl fmt::Display for QueueName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Whether every character is one pg-boss allows in an object name: ASCII alphanumerics,
/// underscores, hyphens, periods and forward slashes.
pub(crate) fn is_object_name(value: &str) -> bool {
    value.chars().all(is_allowed)
}

fn is_allowed(character: char) -> bool {
    character.is_ascii_alphanumeric() || ALLOWED_SYMBOLS.contains(&character)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_from_a_str() {
        assert_eq!(
            "jobs".parse::<QueueName>().unwrap(),
            QueueName::try_from("jobs").unwrap()
        );
        assert!(matches!(
            "bad name".parse::<QueueName>(),
            Err(Error::InvalidQueueName(_))
        ));
    }

    #[test]
    fn accepts_a_simple_name() {
        let name = QueueName::try_from("jobs").unwrap();
        assert_eq!(name.as_str(), "jobs");
    }

    #[test]
    fn accepts_letters_digits_and_allowed_symbols() {
        for raw in [
            "email_send_2",
            "email.welcome",
            "a-b",
            "tenant/emails",
            "A_b.c-d/9",
        ] {
            let result = QueueName::try_from(raw);
            assert!(
                result.is_ok(),
                "expected '{raw}' to be accepted, got {result:?}"
            );
        }
    }

    #[test]
    fn rejects_non_ascii_letters_like_upstream_regex() {
        let result = QueueName::try_from("cañón");
        assert!(matches!(
            result,
            Err(Error::InvalidQueueName(_))
        ));
    }

    #[test]
    fn rejects_an_empty_name() {
        let result = QueueName::try_from("");
        assert!(matches!(result, Err(Error::InvalidQueueName(name)) if name.is_empty()));
    }

    #[test]
    fn rejects_names_with_disallowed_characters() {
        for raw in ["a b", "a@b", "a:b", "a*b", "a'b"] {
            let result = QueueName::try_from(raw);
            assert!(
                matches!(&result, Err(Error::InvalidQueueName(name)) if name == raw),
                "expected '{raw}' to be rejected, got {result:?}"
            );
        }
    }

    #[test]
    fn displays_as_the_raw_name() {
        let name = QueueName::try_from("tenant/emails").unwrap();
        assert_eq!(name.to_string(), "tenant/emails");
    }
}

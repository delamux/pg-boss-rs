use std::{fmt, str::FromStr};

use crate::Error;

/// How a queue limits the jobs it holds. Each policy except `Standard` is enforced by a unique index.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum QueuePolicy {
    /// No limits.
    #[default]
    Standard,
    /// At most one queued job per singleton key.
    Short,
    /// At most one active job per singleton key.
    Singleton,
    /// At most one job per state per singleton key, up to active.
    Stately,
    /// At most one queued or active job per singleton key.
    Exclusive,
    /// Jobs with the same singleton key run one at a time, in order. Every job needs a singleton key.
    KeyStrictFifo,
}

impl QueuePolicy {
    /// Every policy.
    pub const ALL: [QueuePolicy; 6] = [
        QueuePolicy::Standard,
        QueuePolicy::Short,
        QueuePolicy::Singleton,
        QueuePolicy::Stately,
        QueuePolicy::Exclusive,
        QueuePolicy::KeyStrictFifo,
    ];

    /// The policy as Postgres stores it.
    pub const fn as_str(self) -> &'static str {
        match self {
            QueuePolicy::Standard => "standard",
            QueuePolicy::Short => "short",
            QueuePolicy::Singleton => "singleton",
            QueuePolicy::Stately => "stately",
            QueuePolicy::Exclusive => "exclusive",
            QueuePolicy::KeyStrictFifo => "key_strict_fifo",
        }
    }

    /// Fails when this policy orders jobs by singleton key and `key` is none.
    pub(crate) fn check_singleton_key(self, key: Option<&str>) -> Result<(), Error> {
        if self == QueuePolicy::KeyStrictFifo && key.is_none() {
            return Err(Error::InvalidOption {
                option: "singleton_key",
                rule: "required by key_strict_fifo queues",
            });
        }
        Ok(())
    }
}

impl FromStr for QueuePolicy {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|policy| policy.as_str() == value)
            .ok_or_else(|| Error::UnknownQueuePolicy(value.to_string()))
    }
}

impl fmt::Display for QueuePolicy {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_key_strict_fifo_queues_need_a_singleton_key_on_every_job() {
        assert!(matches!(
            QueuePolicy::KeyStrictFifo.check_singleton_key(None),
            Err(Error::InvalidOption {
                option: "singleton_key",
                ..
            })
        ));
        assert!(
            QueuePolicy::KeyStrictFifo
                .check_singleton_key(Some("k"))
                .is_ok()
        );
        assert!(QueuePolicy::Standard.check_singleton_key(None).is_ok());
    }

    #[test]
    fn round_trips_every_policy_through_its_text() {
        for policy in QueuePolicy::ALL {
            assert_eq!(
                policy.as_str().parse::<QueuePolicy>().unwrap(),
                policy
            );
        }
    }

    #[test]
    fn parses_exclusive() {
        assert_eq!(
            "exclusive".parse::<QueuePolicy>().unwrap(),
            QueuePolicy::Exclusive
        );
    }

    #[test]
    fn defaults_to_standard() {
        assert_eq!(
            QueuePolicy::default(),
            QueuePolicy::Standard
        );
    }

    #[test]
    fn rejects_unknown_text() {
        assert!(matches!(
            "fifo".parse::<QueuePolicy>(),
            Err(Error::UnknownQueuePolicy(_))
        ));
    }
}

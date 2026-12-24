use std::time::Duration;

use super::QueueName;
use crate::Error;

/// What [`PgBoss::drain_with`](crate::PgBoss::drain_with) waits for: every queue by default, or
/// one queue, with no time limit unless one is set.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DrainOptions {
    queue: Option<QueueName>,
    timeout: Option<Duration>,
}

impl DrainOptions {
    /// Waits for one queue only. Fails when the name is not a valid queue name.
    pub fn queue(name: &str) -> Result<Self, Error> {
        Ok(Self {
            queue: Some(QueueName::try_from(name)?),
            timeout: None,
        })
    }

    /// Stops waiting after `timeout`, reporting what was settled so far. Must be more than zero.
    #[must_use]
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    pub(crate) fn covers(&self, queue: &QueueName) -> bool {
        self.queue.as_ref().is_none_or(|name| name == queue)
    }

    pub(crate) fn time_limit(&self) -> Result<Option<Duration>, Error> {
        if self.timeout.is_some_and(|timeout| timeout.is_zero()) {
            return Err(Error::InvalidOption {
                option: "timeout",
                rule: "must be more than 0",
            });
        }
        Ok(self.timeout)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name(queue: &str) -> QueueName {
        QueueName::try_from(queue).unwrap()
    }

    #[test]
    fn by_default_covers_every_queue_without_a_time_limit() {
        let options = DrainOptions::default();
        assert!(options.covers(&name("a")) && options.covers(&name("b")));
        assert_eq!(options.time_limit().unwrap(), None);
    }

    #[test]
    fn a_queue_covers_only_that_queue() {
        let options = DrainOptions::queue("a").unwrap();
        assert!(options.covers(&name("a")));
        assert!(!options.covers(&name("b")));
    }

    #[test]
    fn refuses_an_invalid_queue_name() {
        assert!(matches!(
            DrainOptions::queue(""),
            Err(Error::InvalidQueueName { .. })
        ));
    }

    #[test]
    fn refuses_a_zero_timeout() {
        let options = DrainOptions::default().timeout(Duration::ZERO);
        assert!(matches!(
            options.time_limit(),
            Err(Error::InvalidOption {
                option: "timeout",
                ..
            })
        ));
    }

    #[test]
    fn keeps_a_timeout() {
        let options = DrainOptions::default().timeout(Duration::from_secs(5));
        assert_eq!(
            options.time_limit().unwrap(),
            Some(Duration::from_secs(5))
        );
    }
}

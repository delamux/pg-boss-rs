use std::{error::Error, fmt, time::Duration};

/// Wraps a handler error to say a service the job needs is unavailable, such as a mail provider
/// that is down or an API out of credit: the jobs go back to their queue without spending a
/// retry and run again after [`Unavailable::retry_after`], or the queue's retry delay. They still
/// expire when their retention runs out, counted from when they were sent. Found anywhere in the
/// error's `source()` chain; a [`Permanent`](crate::Permanent) in the same chain wins. pg-boss on
/// Node.js has no counterpart: its workers spend a retry on every error.
#[derive(Debug)]
pub struct Unavailable {
    error: Box<dyn Error + Send + Sync>,
    delay: Option<Duration>,
}

impl Unavailable {
    /// Marks `error` (any error, or a message) as a service being unavailable.
    pub fn new(error: impl Into<Box<dyn Error + Send + Sync>>) -> Self {
        Self {
            error: error.into(),
            delay: None,
        }
    }

    /// How long the jobs wait before they run again, such as a `Retry-After` header gives.
    /// Defaults to the queue's retry delay and backoff.
    #[must_use]
    pub fn retry_after(mut self, delay: Duration) -> Self {
        self.delay = Some(delay);
        self
    }

    pub(crate) fn delay(&self) -> Option<Duration> {
        self.delay
    }

    /// The wrapped error.
    pub fn into_inner(self) -> Box<dyn Error + Send + Sync> {
        self.error
    }
}

impl fmt::Display for Unavailable {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt(formatter)
    }
}

impl Error for Unavailable {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(self.error.as_ref())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn its_message_is_the_wrapped_errors() {
        assert_eq!(
            Unavailable::new("resend is down").to_string(),
            "resend is down"
        );
    }

    #[test]
    fn it_has_no_delay_of_its_own_by_default() {
        assert_eq!(
            Unavailable::new("resend is down").delay(),
            None
        );
    }

    #[test]
    fn it_carries_the_delay_it_asks_for() {
        let error = Unavailable::new("rate limited").retry_after(Duration::from_secs(30));
        assert_eq!(
            error.delay(),
            Some(Duration::from_secs(30))
        );
    }
}

//! How a client stops.

use std::time::Duration;

/// Least time a graceful stop waits.
const MIN_TIMEOUT: Duration = Duration::from_secs(1);
/// How long a graceful stop waits by default.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// How [`crate::PgBoss::stop_with`] ends running work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StopOptions {
    graceful: bool,
    timeout: Duration,
    close: bool,
}

impl Default for StopOptions {
    fn default() -> Self {
        Self {
            graceful: true,
            timeout: DEFAULT_TIMEOUT,
            close: true,
        }
    }
}

impl StopOptions {
    /// Whether handlers and a running deferred migration command get `timeout` to finish.
    /// Without it, held jobs fail and a running command is cancelled at once. Defaults to true.
    pub fn graceful(mut self, graceful: bool) -> Self {
        self.graceful = graceful;
        self
    }

    /// How long a graceful stop waits, at least one second. Defaults to 30 seconds.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout.max(MIN_TIMEOUT);
        self
    }

    /// Whether a pool the client opened from a connection string is closed. A pool handed to the
    /// builder is never closed. Defaults to true.
    pub fn close(mut self, close: bool) -> Self {
        self.close = close;
        self
    }

    /// How long running work may still take: the timeout, or nothing for a stop that is not
    /// graceful.
    pub fn grace(&self) -> Duration {
        match self.graceful {
            true => self.timeout,
            false => Duration::ZERO,
        }
    }

    /// Whether to close an owned pool.
    pub fn closes(&self) -> bool {
        self.close
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_graceful_stop_waits_its_timeout_and_never_less_than_a_second() {
        assert_eq!(
            StopOptions::default().grace(),
            DEFAULT_TIMEOUT
        );
        assert_eq!(
            StopOptions::default()
                .timeout(Duration::from_millis(10))
                .grace(),
            MIN_TIMEOUT
        );
        assert_eq!(
            StopOptions::default().graceful(false).grace(),
            Duration::ZERO
        );
    }
}

//! How a client starts, and how long it waits before trying again.

use std::{num::NonZeroU32, time::Duration};

/// Longest wait between two start attempts.
const START_RETRY_MAX: Duration = Duration::from_secs(30);
/// Wait before the second listener attempt; it doubles up to [`LISTEN_RETRY_MAX`].
const LISTEN_RETRY_BASE: Duration = Duration::from_secs(1);
/// Longest wait between two listener attempts.
const LISTEN_RETRY_MAX: Duration = Duration::from_secs(30);
/// Doublings after which the listener wait stops growing (1s × 2⁵ already passes the cap).
const LISTEN_RETRY_DOUBLINGS: u32 = 5;

/// How [`crate::PgBoss::start_with`] starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StartOptions {
    attempts: NonZeroU32,
}

impl Default for StartOptions {
    fn default() -> Self {
        Self {
            attempts: NonZeroU32::MIN,
        }
    }
}

impl StartOptions {
    /// How many times `start` tries before it gives up, waiting 1, 2, 4… seconds (at most 30)
    /// between tries. A configuration pg-boss refuses fails at once. Defaults to 1.
    pub fn attempts(mut self, attempts: NonZeroU32) -> Self {
        self.attempts = attempts;
        self
    }

    /// The attempts allowed.
    pub fn max_attempts(&self) -> u32 {
        self.attempts.get()
    }
}

/// The wait after failed start attempt `attempt` (counted from 1): 2^(attempt - 1) seconds, at
/// most 30.
pub(crate) fn start_retry_delay(attempt: u32) -> Duration {
    attempt
        .checked_sub(1)
        .and_then(|exponent| 2u64.checked_pow(exponent))
        .map_or(START_RETRY_MAX, Duration::from_secs)
        .min(START_RETRY_MAX)
}

/// The wait before the next listener attempt, `retry` counting the attempts already made from 0:
/// 1 second, doubling to at most 30.
pub(crate) fn listen_retry_delay(retry: u32) -> Duration {
    (LISTEN_RETRY_BASE * 2u32.pow(retry.min(LISTEN_RETRY_DOUBLINGS))).min(LISTEN_RETRY_MAX)
}

/// Whether the database holds a schema newer than the one this crate uses.
pub(crate) fn is_newer_schema(stored: Option<i32>, release: i32) -> bool {
    stored.is_some_and(|stored| stored > release)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_retries_double_up_to_thirty_seconds() {
        let waits: Vec<u64> = (1..=7)
            .map(|attempt| start_retry_delay(attempt).as_secs())
            .collect();
        assert_eq!(waits, vec![1, 2, 4, 8, 16, 30, 30]);
        assert_eq!(start_retry_delay(200), START_RETRY_MAX);
    }

    #[test]
    fn listen_retries_double_up_to_thirty_seconds() {
        let waits: Vec<u64> = (0..8)
            .map(|retry| listen_retry_delay(retry).as_secs())
            .collect();
        assert_eq!(waits, vec![1, 2, 4, 8, 16, 30, 30, 30]);
    }

    #[test]
    fn start_defaults_to_one_attempt() {
        assert_eq!(
            StartOptions::default().max_attempts(),
            1
        );
        let three = StartOptions::default().attempts(NonZeroU32::new(3).unwrap());
        assert_eq!(three.max_attempts(), 3);
    }

    #[test]
    fn only_a_higher_stored_version_is_newer() {
        assert!(is_newer_schema(Some(50), 49));
        assert!(!is_newer_schema(Some(49), 49));
        assert!(!is_newer_schema(None, 49));
    }
}

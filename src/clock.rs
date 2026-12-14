//! The wall clock a client reads (upstream `config.clock`).
//!
//! Timers are not part of it: every interval a client waits runs on tokio's timer, which a test
//! drives with `tokio::time::pause` and `tokio::time::advance`. What a [`Clock`] decides is the
//! instant the client believes it is, where it reads its own time rather than the database's: the
//! clock skew check, the default start of [`crate::PgBoss::preview_schedule`], and whether a
//! recurrence rule given to [`crate::PgBoss::schedule`] still has occurrences.

use std::fmt::Debug;

use crate::Timestamp;

/// A source of the current instant.
pub trait Clock: Debug + Send + Sync {
    /// The current instant.
    fn now(&self) -> Timestamp;
}

/// The host's clock. The default.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Timestamp {
        Timestamp::now()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_system_clock_reads_the_host_time() {
        let before = Timestamp::now();
        let read = SystemClock.now();
        assert!(read >= before && read <= Timestamp::now());
    }
}

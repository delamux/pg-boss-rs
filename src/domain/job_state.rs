use std::{fmt, str::FromStr};

use crate::Error;

/// Lifecycle state of a job. The order matches the Postgres enum, so `Created < Active`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum JobState {
    /// Waiting to be fetched.
    Created,
    /// Failed and waiting to be fetched again.
    Retry,
    /// Fetched by a worker and being processed.
    Active,
    /// Finished successfully.
    Completed,
    /// Cancelled before it finished.
    Cancelled,
    /// Failed with no retries left.
    Failed,
}

impl JobState {
    /// Every state, in enum order.
    pub const ALL: [JobState; 6] = [
        JobState::Created,
        JobState::Retry,
        JobState::Active,
        JobState::Completed,
        JobState::Cancelled,
        JobState::Failed,
    ];

    /// The state as Postgres stores it.
    pub const fn as_str(self) -> &'static str {
        match self {
            JobState::Created => "created",
            JobState::Retry => "retry",
            JobState::Active => "active",
            JobState::Completed => "completed",
            JobState::Cancelled => "cancelled",
            JobState::Failed => "failed",
        }
    }
}

impl FromStr for JobState {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|state| state.as_str() == value)
            .ok_or_else(|| Error::UnknownJobState(value.to_string()))
    }
}

impl fmt::Display for JobState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_every_state_through_its_text() {
        for state in JobState::ALL {
            assert_eq!(
                state.as_str().parse::<JobState>().unwrap(),
                state
            );
        }
    }

    #[test]
    fn rejects_unknown_text() {
        assert!(
            matches!("done".parse::<JobState>(), Err(Error::UnknownJobState(text)) if text == "done")
        );
    }

    #[test]
    fn orders_like_the_postgres_enum() {
        assert!(JobState::Created < JobState::Retry);
        assert!(JobState::Retry < JobState::Active);
        assert!(JobState::Active < JobState::Completed);
    }
}

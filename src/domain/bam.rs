//! BAM ("build after migration"): index builds a migration enqueues in the `bam` table instead of
//! running them inside its transaction, because `CREATE INDEX CONCURRENTLY` cannot run in one.

use std::{fmt, str::FromStr, time::Duration};

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::Error;

/// How often an instance may claim the right to run BAM commands by default. One instance per
/// interval wins it.
pub(crate) const BAM_INTERVAL: Duration = Duration::from_secs(60);
/// Advisory lock key that serializes claiming a command across instances.
pub(crate) const BAM_CLAIM_LOCK: &str = "bamClaim";
/// An in-progress command older than this, whose table no build holds a lock on, was abandoned.
pub(crate) const BAM_LIVENESS_GRACE_SECONDS: u32 = 60 * 5;

const LIST_LIMIT_DEFAULT: u32 = 1000;
const LIST_LIMIT_MAX: u32 = 100_000;

/// Where a BAM command is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BamStatus {
    /// Waiting to run.
    Pending,
    /// Claimed by an instance and running.
    InProgress,
    /// Ran successfully.
    Completed,
    /// Ran and failed; it is attempted again.
    Failed,
    /// Did not match a pg-boss migration, so it was never run.
    Rejected,
}

impl BamStatus {
    /// Every status.
    pub const ALL: [BamStatus; 5] = [
        BamStatus::Pending,
        BamStatus::InProgress,
        BamStatus::Completed,
        BamStatus::Failed,
        BamStatus::Rejected,
    ];

    /// The status as Postgres stores it.
    pub fn as_str(self) -> &'static str {
        match self {
            BamStatus::Pending => "pending",
            BamStatus::InProgress => "in_progress",
            BamStatus::Completed => "completed",
            BamStatus::Failed => "failed",
            BamStatus::Rejected => "rejected",
        }
    }
}

impl fmt::Display for BamStatus {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// A status read from the `bam` table that this crate does not know.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown bam status '{0}'")]
pub struct UnknownBamStatus(pub String);

impl FromStr for BamStatus {
    type Err = UnknownBamStatus;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|status| status.as_str() == value)
            .ok_or_else(|| UnknownBamStatus(value.to_string()))
    }
}

/// One command in the `bam` table.
#[derive(Debug, Clone, PartialEq)]
pub struct BamEntry {
    /// Row id.
    pub id: Uuid,
    /// Name of the migration command, such as `group_fetch_index_build`.
    pub name: String,
    /// Schema version of the migration that enqueued it.
    pub version: i32,
    /// Where it is in its life.
    pub status: BamStatus,
    /// Queue the target table belongs to, for a partition.
    pub queue: Option<String>,
    /// Job table the command targets.
    pub table: String,
    /// SQL it runs.
    pub command: String,
    /// Why the last attempt failed, or why it was rejected.
    pub error: Option<String>,
    /// When it was enqueued.
    pub created_on: DateTime<Utc>,
    /// When the last attempt started.
    pub started_on: Option<DateTime<Utc>>,
    /// When it finished.
    pub completed_on: Option<DateTime<Utc>>,
}

/// How many BAM commands are in one status.
#[derive(Debug, Clone, PartialEq)]
pub struct BamStatusSummary {
    /// The status counted.
    pub status: BamStatus,
    /// Commands in it.
    pub count: i32,
    /// When the newest of them was enqueued.
    pub last_created_on: DateTime<Utc>,
}

/// Which BAM commands [`crate::PgBoss::get_bam_entries`] lists: at most `limit`, after the one
/// with id `after`, the last one of the previous page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BamEntriesQuery {
    pub(crate) after: Option<Uuid>,
    pub(crate) limit: u32,
}

impl Default for BamEntriesQuery {
    fn default() -> Self {
        Self {
            after: None,
            limit: LIST_LIMIT_DEFAULT,
        }
    }
}

impl BamEntriesQuery {
    /// Lists after this command, at most `limit`, from 1 to 100000. The limit defaults to 1000.
    pub fn new(after: Option<Uuid>, limit: Option<u32>) -> Result<Self, Error> {
        let limit = limit.unwrap_or(LIST_LIMIT_DEFAULT);
        Some(Self { after, limit })
            .filter(|query| (1..=LIST_LIMIT_MAX).contains(&query.limit))
            .ok_or(Error::InvalidOption {
                option: "limit",
                rule: "must be between 1 and 100000",
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_round_trips_through_its_stored_form() {
        for status in BamStatus::ALL {
            assert_eq!(
                status.as_str().parse::<BamStatus>(),
                Ok(status)
            );
        }
        assert_eq!(
            "running".parse::<BamStatus>(),
            Err(UnknownBamStatus("running".to_string()))
        );
    }

    #[test]
    fn entries_limit_defaults_and_is_bounded() {
        assert_eq!(
            BamEntriesQuery::new(None, None).unwrap(),
            BamEntriesQuery::default()
        );
        assert_eq!(BamEntriesQuery::default().limit, 1000);
        assert_eq!(
            BamEntriesQuery::new(None, Some(1)).unwrap().limit,
            1
        );
        assert!(BamEntriesQuery::new(None, Some(0)).is_err());
        assert!(BamEntriesQuery::new(None, Some(100_001)).is_err());
    }
}

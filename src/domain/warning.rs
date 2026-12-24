use serde_json::Value;

use super::{Timestamp, WarningId};
use crate::Error;

const DEFAULT_LIMIT: u32 = 1000;
const MAX_LIMIT: u32 = 100_000;

/// Kind of a warning pg-boss raises, as stored in the warning table.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum WarningType {
    /// A statement took longer than the slow query threshold.
    SlowQuery,
    /// A queue holds more waiting jobs than its warning threshold.
    QueueBacklog,
    /// A paused queue has jobs waiting.
    QueuePaused,
    /// An index has grown well past its live size.
    IndexBloat,
    /// The database's xmin horizon is held back.
    XminHorizon,
    /// Autovacuum is off for a pg-boss table.
    AutovacuumDisabled,
    /// Queue counting backed off to let vacuum catch up.
    MonitorBackoff,
    /// The database clock and this host disagree.
    ClockSkew,
    /// A stored schedule cannot be parsed.
    InvalidSchedule,
    /// Transactional workers may exhaust the pool.
    TransactionalPoolHeadroom,
    /// The transaction timeout could not be probed.
    TransactionTimeoutProbe,
    /// A handler outlived its jobs' expiry.
    HandlerOverrun,
    /// The LISTEN/NOTIFY listener could not be established; workers poll meanwhile.
    ListenNotifyUnavailable,
    /// `start` failed and is trying again.
    StartRetry,
    /// The database holds a newer pg-boss schema than this crate uses.
    SchemaNewer,
    /// A kind this version does not know, written by another client.
    Other(String),
}

impl WarningType {
    /// The name stored in the warning table.
    pub fn as_str(&self) -> &str {
        match self {
            WarningType::SlowQuery => "slow_query",
            WarningType::QueueBacklog => "queue_backlog",
            WarningType::QueuePaused => "queue_paused",
            WarningType::IndexBloat => "index_bloat",
            WarningType::XminHorizon => "xmin_horizon",
            WarningType::AutovacuumDisabled => "autovacuum_disabled",
            WarningType::MonitorBackoff => "monitor_backoff",
            WarningType::ClockSkew => "clock_skew",
            WarningType::InvalidSchedule => "invalid_schedule",
            WarningType::TransactionalPoolHeadroom => "transactional_pool_headroom",
            WarningType::TransactionTimeoutProbe => "transaction_timeout_probe",
            WarningType::HandlerOverrun => "handler_overrun",
            WarningType::ListenNotifyUnavailable => "listen_notify_unavailable",
            WarningType::StartRetry => "start_retry",
            WarningType::SchemaNewer => "schema_newer",
            WarningType::Other(name) => name,
        }
    }

    const KNOWN: [WarningType; 15] = [
        WarningType::SlowQuery,
        WarningType::QueueBacklog,
        WarningType::QueuePaused,
        WarningType::IndexBloat,
        WarningType::XminHorizon,
        WarningType::AutovacuumDisabled,
        WarningType::MonitorBackoff,
        WarningType::ClockSkew,
        WarningType::InvalidSchedule,
        WarningType::TransactionalPoolHeadroom,
        WarningType::TransactionTimeoutProbe,
        WarningType::HandlerOverrun,
        WarningType::ListenNotifyUnavailable,
        WarningType::StartRetry,
        WarningType::SchemaNewer,
    ];
}

impl From<String> for WarningType {
    fn from(name: String) -> Self {
        Self::KNOWN
            .into_iter()
            .find(|known| known.as_str() == name)
            .unwrap_or(WarningType::Other(name))
    }
}

/// A warning kept in the warning table.
#[derive(Debug, Clone, PartialEq)]
pub struct PersistedWarning {
    /// Row id, for paging.
    pub id: WarningId,
    /// Kind of warning.
    pub kind: WarningType,
    /// What happened, for people.
    pub message: String,
    /// What happened, for programs.
    pub data: Option<Value>,
    /// When it was raised.
    pub created_on: Timestamp,
}

/// Which persisted warnings to list, newest first.
#[derive(Debug, Clone, PartialEq)]
pub struct WarningsQuery {
    pub(crate) kind: Option<WarningType>,
    pub(crate) after: Option<WarningId>,
    pub(crate) limit: u32,
}

impl Default for WarningsQuery {
    fn default() -> Self {
        Self {
            kind: None,
            after: None,
            limit: DEFAULT_LIMIT,
        }
    }
}

impl WarningsQuery {
    /// Starts building a query.
    pub fn builder() -> WarningsQueryBuilder {
        WarningsQueryBuilder::default()
    }
}

/// Builder for [`WarningsQuery`].
#[derive(Debug, Clone, Default)]
pub struct WarningsQueryBuilder {
    query: WarningsQuery,
}

impl WarningsQueryBuilder {
    /// Only warnings of this kind.
    pub fn kind(mut self, kind: WarningType) -> Self {
        self.query.kind = Some(kind);
        self
    }

    /// Continues a listing after this warning.
    pub fn after(mut self, id: WarningId) -> Self {
        self.query.after = Some(id);
        self
    }

    /// Most warnings to return, from 1 to 100000. Defaults to 1000.
    pub fn limit(mut self, limit: u32) -> Self {
        self.query.limit = limit;
        self
    }

    /// Validates the query.
    pub fn build(self) -> Result<WarningsQuery, Error> {
        let blank_kind = self
            .query
            .kind
            .as_ref()
            .is_some_and(|kind| kind.as_str().is_empty());
        if blank_kind {
            return Err(Error::InvalidOption {
                option: "kind",
                rule: "must not be blank",
            });
        }
        Some(self.query)
            .filter(|query| (1..=MAX_LIMIT).contains(&query.limit))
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
    fn known_names_round_trip() {
        for kind in WarningType::KNOWN {
            assert_eq!(
                WarningType::from(kind.as_str().to_string()),
                kind
            );
        }
        assert_eq!(
            WarningType::from("future_kind".to_string()),
            WarningType::Other("future_kind".into())
        );
    }

    #[test]
    fn query_checks_its_limit_and_kind() {
        assert!(WarningsQuery::builder().limit(0).build().is_err());
        assert!(
            WarningsQuery::builder()
                .kind(WarningType::Other(String::new()))
                .build()
                .is_err()
        );
        assert_eq!(
            WarningsQuery::builder().build().unwrap().limit,
            1000
        );
    }
}

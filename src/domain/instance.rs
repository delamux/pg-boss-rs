use chrono::{DateTime, Utc};
use serde_json::Value;
use uuid::Uuid;

use crate::Error;

const DEFAULT_LIMIT: u32 = 1000;
const MAX_LIMIT: u32 = 100_000;

/// A pg-boss client registered in the instance table, as its last heartbeat left it.
#[derive(Debug, Clone, PartialEq)]
pub struct Instance {
    /// Id of the client.
    pub id: Uuid,
    /// Name the client was given, if any.
    pub name: Option<String>,
    /// Host it runs on.
    pub host: String,
    /// Its process id.
    pub pid: i32,
    /// pg-boss version.
    pub version: String,
    /// Runtime it runs on.
    pub runtime_version: String,
    /// `application_name` of its connections, for joining `pg_stat_activity`.
    pub application_name: Option<String>,
    /// How often it beats.
    pub heartbeat_seconds: i32,
    /// Whether it supervises queues.
    pub supervise: bool,
    /// Whether it sends cron jobs.
    pub schedule: bool,
    /// Whether it migrates the schema.
    pub migrate: bool,
    /// Whether it records queue stats.
    pub persist_queue_stats: bool,
    /// Whether it records warnings.
    pub persist_warnings: bool,
    /// Pool size limit at the last heartbeat.
    pub pool_max: Option<i32>,
    /// Open connections at the last heartbeat.
    pub pool_total: Option<i32>,
    /// Idle connections at the last heartbeat.
    pub pool_idle: Option<i32>,
    /// Callers waiting for a connection at the last heartbeat.
    pub pool_waiting: Option<i32>,
    /// One entry per `work` call.
    pub workers: Value,
    /// Process metrics, when the client samples them.
    pub metrics: Option<Value>,
    /// Options it runs with, never connection details.
    pub config: Value,
    /// Lives on this name and host that ended without `stop` before this one started.
    pub crash_restarts: i32,
    /// When the first of those crashed.
    pub crash_restarts_since: Option<DateTime<Utc>>,
    /// When it registered.
    pub started_on: DateTime<Utc>,
    /// Its last heartbeat.
    pub heartbeat_on: DateTime<Utc>,
    /// Set by a graceful stop; a crashed client goes quiet instead.
    pub stopped_on: Option<DateTime<Utc>>,
    /// Not stopped, and heard from within three heartbeats.
    pub live: bool,
}

/// Which instances to list, oldest start first.
#[derive(Debug, Clone, PartialEq)]
pub struct InstancesQuery {
    pub(crate) after: Option<Uuid>,
    pub(crate) limit: u32,
}

impl Default for InstancesQuery {
    fn default() -> Self {
        Self {
            after: None,
            limit: DEFAULT_LIMIT,
        }
    }
}

impl InstancesQuery {
    /// Lists after this instance, at most `limit`, from 1 to 100000.
    pub fn new(after: Option<Uuid>, limit: Option<u32>) -> Result<Self, Error> {
        let limit = limit.unwrap_or(DEFAULT_LIMIT);
        Some(Self { after, limit })
            .filter(|query| (1..=MAX_LIMIT).contains(&query.limit))
            .ok_or(Error::InvalidOption {
                option: "limit",
                rule: "must be between 1 and 100000",
            })
    }
}

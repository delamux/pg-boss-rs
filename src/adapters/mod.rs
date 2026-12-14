//! Adapters: the only place third-party libraries with a volatile API are spoken to.
//!
//! The rest of the crate works with its own types (ids, timestamps, timezones, recurrences,
//! telemetry hooks, SQL statements and rows, tasks and timers); each module here translates them
//! to one library. Replacing a library means writing a new adapter beside the old one and pointing
//! the aliases below at it.

pub(crate) mod cron_croner;
pub(crate) mod rrule_rrule;
pub(crate) mod rt_tokio;
pub(crate) mod sql_sqlx;
#[cfg(feature = "opentelemetry")]
pub(crate) mod telemetry_otel;
pub(crate) mod time_chrono;

/// The cron engine in use.
pub(crate) use cron_croner::CronerSchedule as CronEngine;
/// The recurrence-rule engine in use.
pub(crate) use rrule_rrule::RruleSchedule as RuleEngine;
/// The async runtime in use.
pub(crate) use rt_tokio as rt;
/// The SQL driver in use.
pub(crate) use sql_sqlx as sql;
/// The time adapter in use.
pub(crate) use time_chrono as time;
#[cfg(feature = "chrono")]
pub use time_chrono::TimestampOutOfRange;

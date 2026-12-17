//! Adapters: the only place third-party libraries with a volatile API are spoken to.
//!
//! The rest of the crate works with its own types (ids, timestamps, timezones, recurrences,
//! telemetry hooks, SQL statements and rows, tasks and timers); each module here translates them
//! to one library. Replacing a library means writing a new adapter beside the old one and pointing
//! the aliases below at it.

#[cfg(feature = "codec-aes-gcm")]
pub(crate) mod codec_aes_gcm;
#[cfg(feature = "codec-zstd")]
pub(crate) mod codec_zstd;
pub(crate) mod cron_croner;
pub(crate) mod encoding_base64;
pub(crate) mod host_procfs;
#[cfg(feature = "chrono")]
pub(crate) mod interop_chrono;
pub(crate) mod random_uuid;
pub(crate) mod rrule_rrule;
pub(crate) mod rt_tokio;
pub(crate) mod sql_sqlx;
#[cfg(feature = "metrics")]
pub(crate) mod telemetry_metrics;
#[cfg(feature = "opentelemetry")]
pub(crate) mod telemetry_otel;
pub(crate) mod time_jiff;

#[cfg(feature = "codec-aes-gcm")]
pub use codec_aes_gcm::AesGcm;
#[cfg(feature = "codec-zstd")]
pub use codec_zstd::Zstd;
/// The cron engine in use.
pub(crate) use cron_croner::CronerSchedule as CronEngine;
/// How bytes are written as text inside JSON.
pub(crate) use encoding_base64 as text_encoding;
/// Where this process reads its own resource use and limits.
pub(crate) use host_procfs as host;
#[cfg(feature = "chrono")]
pub use interop_chrono::TimestampOutOfRange;
/// The source of random draws in use.
pub(crate) use random_uuid as random;
/// The recurrence-rule engine in use.
pub(crate) use rrule_rrule::RruleSchedule as RuleEngine;
/// The async runtime in use.
pub(crate) use rt_tokio as rt;
/// The SQL driver in use.
pub(crate) use sql_sqlx as sql;
/// The time adapter in use.
pub(crate) use time_jiff as time;

//! A PostgreSQL job queue for Rust, inspired by [pg-boss](https://github.com/timgit/pg-boss) and
//! database-compatible with pg-boss 12.42 (schema version 49): Rust and Node.js workers can share
//! the same queues.
//!
//! # Quick start
//!
//! ```no_run
//! use pg_boss::{HandlerError, PgBoss, QueueOptions, SendOptions, WorkOptions};
//! use serde_json::{Value, json};
//!
//! # async fn run() -> Result<(), pg_boss::Error> {
//! let boss = PgBoss::builder()
//!     .connection_string("postgres://postgres:postgres@localhost/app")
//!     .build()?;
//! boss.start().await?; // installs or migrates the schema, then starts maintenance
//!
//! boss.create_queue("emails", QueueOptions::default()).await?;
//! boss.send("emails", json!({"to": "ana@example.com"})).await?;
//!
//! boss.work("emails", WorkOptions::default(), |jobs| async move {
//!     for job in &jobs {
//!         println!("sending to {}", job.data()["to"]);
//!     }
//!     Ok::<Value, HandlerError>(Value::Null)
//! })
//! .await?;
//! # Ok(())
//! # }
//! ```
//!
//! # Where to look
//!
//! - Sending: [`PgBoss::send`], [`PgBoss::insert`], [`PgBoss::flow`], [`PgBoss::send_typed`].
//! - Working: [`PgBoss::work`], [`TypedQueue::work`], [`PgBoss::work_per_job`],
//!   [`PgBoss::work_transactional`], [`PgBoss::fetch`] with [`PgBoss::complete`] and
//!   [`PgBoss::fail`]. Handlers can watch [`Job::signal`] to stop early.
//! - Middleware: [`middleware`].
//! - Queues and policies: [`PgBoss::create_queue`], [`QueueOptions`], [`QueuePolicy`].
//! - Schedules: [`PgBoss::schedule`] with cron or RRULE recurrences.
//! - Operations: [`PgBoss::events`], [`PgBoss::stop_with`], [`PgBoss::queue_stats`].
//! - Schema administration and the CLI: [`admin`].
//! - Value types: ids such as [`JobId`] and [`WorkerId`], [`Timestamp`], [`TimeZone`] and
//!   [`Payload`]. With the `chrono` feature, [`Timestamp`] converts to and from chrono.
//!
//! The `examples/` folder has runnable programs for each of these.

mod activity;
mod adapters;
pub mod admin;
#[cfg(doctest)]
mod book;
mod client;
mod clock;
mod db;
mod domain;
mod error;
mod events;
#[cfg(fuzzing)]
#[doc(hidden)]
pub mod fuzzing;
mod maintenance;
mod manager;
pub mod middleware;
mod plans;
mod rt;
mod schema;
mod scoped;
mod sync;
mod telemetry;
mod work;

#[cfg(feature = "codec-aes-gcm")]
pub use adapters::AesGcm;
#[cfg(feature = "chrono")]
pub use adapters::TimestampOutOfRange;
#[cfg(feature = "codec-zstd")]
pub use adapters::Zstd;
pub use client::{PgBoss, PgBossBuilder};
pub use clock::{Clock, SystemClock};
pub use domain::{
    Backoff, Chain, CircuitBreaker, CodecError, CommandResponse, CompleteOptions, CronExpression,
    DependencyOutput, DependencyRef, EventName, FetchOptions, FetchOptionsBuilder, FindJobs,
    FindJobsBuilder, FlowJob, GroupConcurrency, Job, JobAttempt, JobDetails, JobGroup, JobOutcome,
    JobRefs, JobResult, JobSource, JobState, JobTarget, JobUpdate, JobUpdateBuilder, KeyMatch,
    MissedPolicy, OffWorkOptions, Patch, PayloadCodec, Permanent, Progress, Queue, QueueCounts,
    QueueDeltas, QueueName, QueueOptions, QueueOptionsBuilder, QueuePolicy, RateLimit,
    RecurrenceRule, RedriveOptions, RedriveOptionsBuilder, RedrivePreview, Schedule, ScheduleKind,
    ScheduleOptions, ScheduleOptionsBuilder, SchedulePrecision, SchemaName, SendOptions,
    SendOptionsBuilder, StartAfter, Subscription, Unavailable, UpdateQueueOptions,
    UpdateQueueOptionsBuilder, UpsertResult, WorkOptions, WorkOptionsBuilder,
};
pub use domain::{BamEntriesQuery, BamEntry, BamStatus, BamStatusSummary, UnknownBamStatus};
pub use domain::{BamId, InstanceId, JobId, ParseIdError, WarningId, WorkerId};
pub use domain::{
    ColumnMismatch, ConstraintDrift, DefinitionMismatch, EnumDrift, IndexBloat, IndexRef,
    InvalidIndex, PartitionDrift, ReindexOptions, ReindexOptionsBuilder, ReindexReport,
    SchemaDriftReport, StubOwner, TableColumnDrift,
};
pub use domain::{DrainOptions, Page, PreviewOptions, SchemaSetup, StartOptions, StopOptions};
pub use domain::{
    Instance, InstancesQuery, LatencyPercentile, PersistedWarning, QueueStats, QueueStatsOptions,
    QueueStatsOptionsBuilder, StatsAggregate, StatsBucket, WarningType, WarningsQuery,
    WarningsQueryBuilder, add_bins, percentile,
};
pub use domain::{ParseTimestampError, TimeZone, Timestamp};
pub use domain::{SuperviseOptions, SuperviseOptionsBuilder};
pub use error::Error;
pub use work::drain::DrainResult;

/// A job's payload, output or any other JSON value pg-boss stores. JSON is the database contract,
/// so this is `serde_json::Value` itself.
pub type Payload = serde_json::Value;
pub use domain::{CancelReason, JobSignal};
pub use events::{BamEvent, Event, EventStream, EventStreamError, WipData, WorkerState};
pub use manager::{JobLease, JobTransaction, TypedJob, TypedLease, TypedQueue};
pub use scoped::Scoped;
#[cfg(feature = "opentelemetry")]
pub use telemetry::TelemetryOptions;
pub use work::spy::{JobSpy, SpyJob, SpyState};
pub use work::worker::HandlerError;

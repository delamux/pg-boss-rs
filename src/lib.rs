//! A PostgreSQL job queue for Rust, inspired by [pg-boss](https://github.com/timgit/pg-boss) and database-compatible with pg-boss 12.42 (schema version 49).

mod activity;
pub mod admin;
mod bam;
mod client;
mod contractor;
mod db;
mod domain;
mod drain;
mod drifter;
mod error;
mod events;
mod manager;
mod metrics;
mod migrations;
mod notifier;
mod nurse;
mod plans;
mod registrar;
mod rows;
mod signal;
mod spy;
mod supervisor;
mod telemetry;
mod timekeeper;
mod vacuum;
mod worker;

pub use client::{PgBoss, PgBossBuilder};
pub use domain::StopOptions;
pub use domain::{
    Backoff, CommandResponse, CompleteOptions, CronExpression, DependencyRef, EventName,
    FetchOptions, FetchOptionsBuilder, FindJobs, FindJobsBuilder, FlowJob, GroupConcurrency, Job,
    JobAttempt, JobDetails, JobGroup, JobOutcome, JobRefs, JobResult, JobSource, JobState,
    JobTarget, JobUpdate, JobUpdateBuilder, KeyMatch, MissedPolicy, Patch, Queue, QueueCounts,
    QueueDeltas, QueueName, QueueOptions, QueueOptionsBuilder, QueuePolicy, RecurrenceRule,
    RedriveOptions, RedriveOptionsBuilder, RedrivePreview, Schedule, ScheduleKind, ScheduleOptions,
    ScheduleOptionsBuilder, SchedulePrecision, SchemaName, SendOptions, SendOptionsBuilder,
    StartAfter, Subscription, UpdateQueueOptions, UpdateQueueOptionsBuilder, UpsertResult,
    WorkOptions, WorkOptionsBuilder,
};
pub use domain::{BamEntriesQuery, BamEntry, BamStatus, BamStatusSummary, UnknownBamStatus};
pub use domain::{
    ColumnMismatch, ConstraintDrift, DefinitionMismatch, EnumDrift, IndexBloat, IndexRef,
    InvalidIndex, PartitionDrift, ReindexOptions, ReindexOptionsBuilder, ReindexReport,
    SchemaDriftReport, TableColumnDrift,
};
pub use domain::{
    Instance, InstancesQuery, LatencyPercentile, PersistedWarning, QueueStats, QueueStatsOptions,
    QueueStatsOptionsBuilder, StatsAggregate, StatsBucket, WarningType, WarningsQuery,
    WarningsQueryBuilder, add_bins, percentile,
};
pub use domain::{SuperviseOptions, SuperviseOptionsBuilder};
pub use drain::DrainResult;
pub use error::Error;
pub use events::{Event, WipData, WorkerState};
pub use manager::JobTransaction;
pub use signal::{CancelReason, JobSignal};
pub use spy::{JobSpy, SpyJob, SpyState};
#[cfg(feature = "opentelemetry")]
pub use telemetry::TelemetryOptions;
pub use worker::HandlerError;

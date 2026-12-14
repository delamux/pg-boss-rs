use crate::{
    Error,
    db::from_row,
    domain::{
        Backoff, Job, JobDetails, JobSource, Queue, QueueCounts, QueueDeltas, QueueName, Timestamp,
        seconds,
    },
};

#[derive(Debug)]
pub(crate) struct QueueRow {
    name: String,
    policy: String,
    retry_limit: i32,
    retry_delay: i32,
    retry_backoff: bool,
    retry_delay_max: Option<i32>,
    expire_seconds: i32,
    retention_seconds: i32,
    deletion_seconds: i32,
    partition: bool,
    heartbeat_seconds: Option<i32>,
    notify: bool,
    paused_on: Option<Timestamp>,
    dead_letter: Option<String>,
    deferred_count: i32,
    blocked_count: i32,
    warning_queued: i32,
    queued_count: i32,
    ready_count: i32,
    active_count: i32,
    failed_count: i32,
    total_count: i32,
    created_delta: i32,
    completed_delta: i32,
    failed_delta: i32,
    delta_seconds: Option<i32>,
    delta_on: Option<Timestamp>,
    wait_bins: Option<Vec<i32>>,
    run_bins: Option<Vec<i32>>,
    ready_oldest_seconds: Option<i32>,
    singletons_active: Option<Vec<String>>,
    table_name: String,
    created_on: Timestamp,
    updated_on: Timestamp,
}

from_row!(QueueRow {
    name,
    policy,
    retry_limit,
    retry_delay,
    retry_backoff,
    retry_delay_max,
    expire_seconds,
    retention_seconds,
    deletion_seconds,
    partition,
    heartbeat_seconds,
    notify,
    paused_on,
    dead_letter,
    deferred_count,
    blocked_count,
    warning_queued,
    queued_count,
    ready_count,
    active_count,
    failed_count,
    total_count,
    created_delta,
    completed_delta,
    failed_delta,
    delta_seconds,
    delta_on,
    wait_bins,
    run_bins,
    ready_oldest_seconds,
    singletons_active,
    table_name,
    created_on,
    updated_on,
});

impl TryFrom<QueueRow> for Queue {
    type Error = Error;

    fn try_from(row: QueueRow) -> Result<Self, Self::Error> {
        Ok(Queue {
            name: QueueName::try_from(row.name)?,
            policy: row.policy.parse()?,
            partition: row.partition,
            table: row.table_name,
            dead_letter: row.dead_letter.map(QueueName::try_from).transpose()?,
            retry_limit: count(row.retry_limit),
            retry_delay: seconds(row.retry_delay),
            backoff: Backoff::from_columns(row.retry_backoff, row.retry_delay_max),
            expire_in: seconds(row.expire_seconds),
            retention: seconds(row.retention_seconds),
            delete_after: seconds(row.deletion_seconds),
            heartbeat: row.heartbeat_seconds.map(seconds),
            notify: row.notify,
            warning_queue_size: count(row.warning_queued),
            paused_on: row.paused_on,
            counts: QueueCounts {
                deferred: count(row.deferred_count),
                blocked: count(row.blocked_count),
                queued: count(row.queued_count),
                ready: count(row.ready_count),
                active: count(row.active_count),
                failed: count(row.failed_count),
                total: count(row.total_count),
            },
            deltas: QueueDeltas {
                created: count(row.created_delta),
                completed: count(row.completed_delta),
                failed: count(row.failed_delta),
                seconds: row.delta_seconds.map(count),
                on: row.delta_on,
                wait_bins: row.wait_bins.map(widen),
                run_bins: row.run_bins.map(widen),
                ready_oldest_seconds: row.ready_oldest_seconds.map(count),
            },
            singletons_active: row.singletons_active,
            created_on: row.created_on,
            updated_on: row.updated_on,
        })
    }
}

fn widen(bins: Vec<i32>) -> Vec<i64> {
    bins.into_iter().map(i64::from).collect()
}

pub(crate) fn count(value: i32) -> u32 {
    u32::try_from(value).unwrap_or_default()
}

#[derive(Debug)]
pub(crate) struct JobRow {
    id: crate::domain::JobId,
    name: String,
    data: Option<serde_json::Value>,
    retry_count: i32,
    expire_seconds: i32,
    heartbeat_seconds: Option<i32>,
    group_id: Option<String>,
    group_tier: Option<String>,
    /// Only fetches that carry a trace context select it.
    trace_context: Option<serde_json::Value>,
}

from_row!(JobRow {
    id,
    name,
    data,
    retry_count,
    expire_seconds,
    heartbeat_seconds,
    group_id,
    group_tier,
    trace_context[if_present],
});

impl TryFrom<JobRow> for Job {
    type Error = Error;

    fn try_from(row: JobRow) -> Result<Self, Self::Error> {
        Ok(Job {
            id: row.id,
            name: QueueName::try_from(row.name)?,
            data: row.data.unwrap_or_default(),
            retry_count: count(row.retry_count),
            expire_in: seconds(row.expire_seconds),
            heartbeat: row.heartbeat_seconds.map(seconds),
            group_id: row.group_id,
            group_tier: row.group_tier,
            trace_context: row.trace_context,
            signal: Default::default(),
        })
    }
}

#[derive(Debug)]
pub(crate) struct JobDetailsRow {
    /// Read from the same row: the details are the job's columns and more.
    job: JobRow,
    policy: Option<String>,
    state: String,
    priority: i32,
    retry_limit: i32,
    retry_delay: i32,
    retry_backoff: bool,
    retry_delay_max: Option<i32>,
    start_after: Timestamp,
    started_on: Option<Timestamp>,
    singleton_key: Option<String>,
    singleton_on: Option<Timestamp>,
    deletion_seconds: i32,
    heartbeat_on: Option<Timestamp>,
    created_on: Timestamp,
    completed_on: Option<Timestamp>,
    keep_until: Timestamp,
    dead_letter: Option<String>,
    output: Option<serde_json::Value>,
    source_name: Option<String>,
    source_id: Option<crate::domain::JobId>,
    source_retry_count: Option<i32>,
    source_output: Option<serde_json::Value>,
    blocked: bool,
    blocking: bool,
    pending_dependencies: i32,
}

from_row!(JobDetailsRow {
    job[flatten],
    policy,
    state,
    priority,
    retry_limit,
    retry_delay,
    retry_backoff,
    retry_delay_max,
    start_after,
    started_on,
    singleton_key,
    singleton_on,
    deletion_seconds,
    heartbeat_on,
    created_on,
    completed_on,
    keep_until,
    dead_letter,
    output,
    source_name,
    source_id,
    source_retry_count,
    source_output,
    blocked,
    blocking,
    pending_dependencies,
});

impl TryFrom<JobDetailsRow> for JobDetails {
    type Error = Error;

    fn try_from(row: JobDetailsRow) -> Result<Self, Self::Error> {
        let source = row
            .source_name
            .zip(row.source_id)
            .map(|(name, id)| JobSource {
                name,
                id,
                retry_count: row.source_retry_count.map(count),
                output: row.source_output,
            });
        Ok(JobDetails {
            job: Job::try_from(row.job)?,
            state: row.state.parse()?,
            policy: row.policy.map(|policy| policy.parse()).transpose()?,
            priority: row.priority,
            retry_limit: count(row.retry_limit),
            retry_delay: seconds(row.retry_delay),
            backoff: Backoff::from_columns(row.retry_backoff, row.retry_delay_max),
            start_after: row.start_after,
            started_on: row.started_on,
            singleton_key: row.singleton_key,
            singleton_on: row.singleton_on,
            delete_after: seconds(row.deletion_seconds),
            heartbeat_on: row.heartbeat_on,
            created_on: row.created_on,
            completed_on: row.completed_on,
            keep_until: row.keep_until,
            dead_letter: row.dead_letter.map(QueueName::try_from).transpose()?,
            output: row.output,
            source,
            blocked: row.blocked,
            blocking: row.blocking,
            pending_dependencies: count(row.pending_dependencies),
        })
    }
}

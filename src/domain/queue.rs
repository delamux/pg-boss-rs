use std::time::Duration;

use chrono::{DateTime, Utc};

use super::{Backoff, QueueName, QueuePolicy};

/// A queue as stored in the database, with the counts of its last monitor pass.
#[derive(Debug, Clone, PartialEq)]
pub struct Queue {
    pub(crate) name: QueueName,
    pub(crate) policy: QueuePolicy,
    pub(crate) partition: bool,
    pub(crate) table: String,
    pub(crate) dead_letter: Option<QueueName>,
    pub(crate) retry_limit: u32,
    pub(crate) retry_delay: Duration,
    pub(crate) backoff: Backoff,
    pub(crate) expire_in: Duration,
    pub(crate) retention: Duration,
    pub(crate) delete_after: Duration,
    pub(crate) heartbeat: Option<Duration>,
    pub(crate) notify: bool,
    pub(crate) warning_queue_size: u32,
    pub(crate) paused_on: Option<DateTime<Utc>>,
    pub(crate) counts: QueueCounts,
    pub(crate) created_on: DateTime<Utc>,
    pub(crate) updated_on: DateTime<Utc>,
}

/// Job counts of a queue, as of its last monitor pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QueueCounts {
    /// Jobs waiting for their start time.
    pub deferred: u32,
    /// Jobs waiting on parent jobs.
    pub blocked: u32,
    /// Jobs in `created` or `retry`.
    pub queued: u32,
    /// Queued jobs that can run now.
    pub ready: u32,
    /// Jobs being processed.
    pub active: u32,
    /// Jobs that failed for good.
    pub failed: u32,
    /// Every job the queue holds.
    pub total: u32,
}

impl Queue {
    /// Queue name.
    pub fn name(&self) -> &QueueName {
        &self.name
    }

    /// Policy chosen at creation.
    pub fn policy(&self) -> QueuePolicy {
        self.policy
    }

    /// Whether the queue has its own job table.
    pub fn partition(&self) -> bool {
        self.partition
    }

    /// Queue that receives jobs which fail with no retries left.
    pub fn dead_letter(&self) -> Option<&QueueName> {
        self.dead_letter.as_ref()
    }

    /// Retries a failed job gets.
    pub fn retry_limit(&self) -> u32 {
        self.retry_limit
    }

    /// Delay before a retry.
    pub fn retry_delay(&self) -> Duration {
        self.retry_delay
    }

    /// How the retry delay grows.
    pub fn backoff(&self) -> Backoff {
        self.backoff
    }

    /// How long a worker may hold a job.
    pub fn expire_in(&self) -> Duration {
        self.expire_in
    }

    /// How long a job may wait before it is deleted.
    pub fn retention(&self) -> Duration {
        self.retention
    }

    /// How long a finished job is kept. Zero keeps it forever.
    pub fn delete_after(&self) -> Duration {
        self.delete_after
    }

    /// Heartbeat interval, when heartbeats are on.
    pub fn heartbeat(&self) -> Option<Duration> {
        self.heartbeat
    }

    /// Whether new jobs wake workers through LISTEN/NOTIFY.
    pub fn notify(&self) -> bool {
        self.notify
    }

    /// Queue size that raises a warning. Zero means no warning.
    pub fn warning_queue_size(&self) -> u32 {
        self.warning_queue_size
    }

    /// When the queue was paused, while it is paused.
    pub fn paused_on(&self) -> Option<DateTime<Utc>> {
        self.paused_on
    }

    /// Whether workers are kept from fetching its jobs.
    pub fn is_paused(&self) -> bool {
        self.paused_on.is_some()
    }

    /// Job counts of the last monitor pass.
    pub fn counts(&self) -> QueueCounts {
        self.counts
    }

    /// When the queue was created.
    pub fn created_on(&self) -> DateTime<Utc> {
        self.created_on
    }

    /// When the queue was last changed.
    pub fn updated_on(&self) -> DateTime<Utc> {
        self.updated_on
    }

    pub(crate) fn table(&self) -> &str {
        &self.table
    }
}

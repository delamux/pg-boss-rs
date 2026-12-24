//! What a client reports as it runs, for callers that subscribe.

use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant},
};

use crate::{
    domain::{BamId, BamStatus, JobId, Progress, QueueName, Timestamp, WarningType, WorkerId},
    rt::{Broadcast, RecvError, Subscription},
    sync::Locked,
};
use serde_json::Value;

/// Events buffered per subscriber; a slower one misses the oldest.
const CAPACITY: usize = 256;
/// Least time between two work-in-progress events.
pub(crate) const WIP_EVERY: Duration = Duration::from_secs(2);

/// The background task an [`Event::Error`] names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EventSource {
    Bam,
    Cron,
    Fetch,
    Flow,
    Lease,
    Notify,
    QueueCache,
    Registrar,
    Reindex,
    Supervise,
    Worker,
}

impl EventSource {
    #[cfg(test)]
    const ALL: [EventSource; 11] = [
        EventSource::Bam,
        EventSource::Cron,
        EventSource::Fetch,
        EventSource::Flow,
        EventSource::Lease,
        EventSource::Notify,
        EventSource::QueueCache,
        EventSource::Registrar,
        EventSource::Reindex,
        EventSource::Supervise,
        EventSource::Worker,
    ];

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            EventSource::Bam => "bam",
            EventSource::Cron => "cron",
            EventSource::Fetch => "fetch",
            EventSource::Flow => "flow",
            EventSource::Lease => "lease",
            EventSource::Notify => "notify",
            EventSource::QueueCache => "queue_cache",
            EventSource::Registrar => "registrar",
            EventSource::Reindex => "reindex",
            EventSource::Supervise => "supervise",
            EventSource::Worker => "worker",
        }
    }
}

/// Something a client did or ran into, as [`crate::PgBoss::events`] streams it.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Event {
    /// A background task failed; it carries on and tries again later.
    Error {
        /// The task: `bam`, `cron`, `fetch`, `flow`, `lease`, `notify`, `queue_cache`,
        /// `registrar`, `reindex`, `supervise` or `worker`.
        source: &'static str,
        /// What went wrong.
        message: String,
    },
    /// Something worth looking at, such as a queue backlog.
    Warning {
        /// Kind of warning, as pg-boss names it.
        kind: String,
        /// What it is about.
        message: String,
        /// What it is about, for programs: the same data a persisted warning keeps.
        data: Value,
    },
    /// The workers that have jobs in hand, at most every two seconds.
    Wip(Vec<WipData>),
    /// LISTEN/NOTIFY is connected and wakes workers.
    Listening {
        /// Attempts since `start` it took to establish the listener; 1 when the first did.
        attempts: u32,
    },
    /// A deferred migration command started, finished, failed or was rejected.
    Bam(BamEvent),
    /// The flow resolver released jobs whose dependencies completed.
    Flow {
        /// Job table the batch was in.
        table: String,
        /// Completed parents processed.
        resolved: u64,
    },
    /// A running job reported how far it has come, through [`crate::PgBoss::progress`].
    Progress {
        /// Its queue.
        queue: QueueName,
        /// The job.
        id: JobId,
        /// What it reported.
        progress: Progress,
    },
    /// A worker's [`crate::CircuitBreaker`] opened: it stops fetching from the queue until a probe,
    /// once `cool_down` has passed, finds the service back.
    CircuitOpened {
        /// The worker's queue.
        queue: QueueName,
        /// How long until the worker lets one job through to probe.
        cool_down: Duration,
    },
    /// A worker's [`crate::CircuitBreaker`] closed after a probe found the service back: the worker
    /// fetches as usual again.
    CircuitClosed {
        /// The worker's queue.
        queue: QueueName,
    },
    /// The client stopped.
    Stopped,
}

/// A deferred migration command changing state, as the `bam` event reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BamEvent {
    /// The command's row id.
    pub id: BamId,
    /// The command's name.
    pub name: String,
    /// What happened to it: in progress, completed, failed or rejected.
    pub status: BamStatus,
    /// The queue it builds for, when it is queue specific.
    pub queue: Option<String>,
    /// The table it builds on.
    pub table: String,
    /// Why it failed or was rejected.
    pub error: Option<String>,
    /// SHA-256 of a rejected command's text, in hex.
    pub command_sha256: Option<String>,
}

/// Where a worker loop is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum WorkerState {
    /// Started, not yet fetched.
    Created,
    /// Fetching and handling jobs.
    Active,
    /// Finishing its batch before it ends.
    Stopping,
}

/// One worker loop's progress, as `getWipData` reports it.
#[derive(Debug, Clone, PartialEq)]
pub struct WipData {
    /// The loop.
    pub id: WorkerId,
    /// The `work` call that started it.
    pub work_id: WorkerId,
    /// Its queue.
    pub name: QueueName,
    /// Where it is.
    pub state: WorkerState,
    /// Jobs in hand.
    pub count: usize,
    /// When it started.
    pub created_on: Timestamp,
    /// When it last fetched.
    pub last_fetched_on: Option<Timestamp>,
    /// When its last batch started.
    pub last_job_started_on: Option<Timestamp>,
    /// When its last batch settled.
    pub last_job_ended_on: Option<Timestamp>,
    /// How long its last batch took.
    pub last_job_duration: Option<Duration>,
    /// Its last batch failure.
    pub last_error: Option<String>,
    /// When that failure happened.
    pub last_error_on: Option<Timestamp>,
}

/// A subscription to a client's events, from [`crate::PgBoss::events`].
///
/// Each subscriber has its own buffer of 256 events; one that falls further behind misses the
/// oldest and hears about it through [`EventStreamError::Lagged`].
#[derive(Debug)]
pub struct EventStream {
    receiver: Subscription<Event>,
}

/// Why [`EventStream::recv`] returned no event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum EventStreamError {
    /// The subscriber fell behind and missed this many events; the next call carries on with the
    /// oldest event still buffered.
    #[error("the event stream missed {0} events")]
    Lagged(u64),
    /// The client is gone and no further event will arrive.
    #[error("the event stream is closed")]
    Closed,
}

impl EventStream {
    /// Waits for the next event.
    pub async fn recv(&mut self) -> Result<Event, EventStreamError> {
        self.receiver
            .recv()
            .await
            .map_err(EventStreamError::from_recv)
    }

    /// The next event if one is buffered, without waiting. `Ok(None)` when there is none yet.
    pub fn try_recv(&mut self) -> Result<Option<Event>, EventStreamError> {
        self.receiver
            .try_recv()
            .map_err(EventStreamError::from_recv)
    }

    /// Another subscription that starts with the events sent from now on.
    pub fn resubscribe(&self) -> Self {
        Self {
            receiver: self.receiver.resubscribe(),
        }
    }
}

impl EventStreamError {
    pub(crate) fn from_recv(error: RecvError) -> Self {
        match error {
            RecvError::Lagged(missed) => EventStreamError::Lagged(missed),
            RecvError::Closed => EventStreamError::Closed,
        }
    }
}

/// The event channel and the worker progress it reports.
#[derive(Debug)]
pub(crate) struct EventBus {
    sender: Broadcast<Event>,
    wip: Mutex<HashMap<WorkerId, WipData>>,
    wip_emitted: Mutex<Option<Instant>>,
    warned: Mutex<HashMap<String, Instant>>,
}

impl Default for EventBus {
    fn default() -> Self {
        Self {
            sender: Broadcast::new(CAPACITY),
            wip: Mutex::default(),
            wip_emitted: Mutex::default(),
            warned: Mutex::default(),
        }
    }
}

impl EventBus {
    pub(crate) fn subscribe(&self) -> EventStream {
        EventStream {
            receiver: self.sender.subscribe(),
        }
    }

    /// Sends to every subscriber; with none, the event is dropped.
    pub(crate) fn emit(&self, event: Event) {
        self.sender.send(event);
    }

    /// Logs and emits a background failure.
    pub(crate) fn error(&self, source: EventSource, error: &dyn std::fmt::Display) {
        let source = source.as_str();
        tracing::error!(%error, source, "background task failed");
        self.emit(Event::Error {
            source,
            message: error.to_string(),
        });
    }

    /// Logs and emits a warning without persisting it.
    pub(crate) fn warning(&self, kind: &WarningType, message: String, data: Value) {
        tracing::warn!(kind = kind.as_str(), %data, "{message}");
        self.emit(Event::Warning {
            kind: kind.as_str().to_string(),
            message,
            data,
        });
    }

    /// Whether a warning about `subject` is due: never raised, or last raised `every` ago.
    pub(crate) fn warning_due(&self, subject: String, every: Duration) -> bool {
        let mut warned = self.warned.locked();
        let due = warned.get(&subject).is_none_or(|at| at.elapsed() >= every);
        if due {
            warned.insert(subject, Instant::now());
        }
        due
    }

    pub(crate) fn join(&self, id: WorkerId, work_id: WorkerId, name: &QueueName) {
        let entry = WipData {
            id,
            work_id,
            name: name.clone(),
            state: WorkerState::Created,
            count: 0,
            created_on: Timestamp::now(),
            last_fetched_on: None,
            last_job_started_on: None,
            last_job_ended_on: None,
            last_job_duration: None,
            last_error: None,
            last_error_on: None,
        };
        self.wip.locked().insert(id, entry);
    }

    pub(crate) fn leave(&self, id: WorkerId) {
        self.wip.locked().remove(&id);
    }

    /// Changes a loop's progress, then reports the workers with jobs in hand if it is time to.
    pub(crate) fn progress(&self, id: WorkerId, change: impl FnOnce(&mut WipData)) {
        if let Some(entry) = self.wip.locked().get_mut(&id) {
            change(entry);
        }
        self.maybe_emit_wip();
    }

    pub(crate) fn wip(&self) -> Vec<WipData> {
        self.wip.locked().values().cloned().collect()
    }

    /// Reports the workers when any has jobs in hand and the last report is old enough.
    pub(crate) fn maybe_emit_wip(&self) {
        let wip = self.wip();
        if !wip.iter().any(|entry| entry.count > 0) {
            return;
        }
        let due = {
            let mut last = self.wip_emitted.locked();
            let due = last.is_none_or(|at| at.elapsed() >= WIP_EVERY);
            if due {
                *last = Some(Instant::now());
            }
            due
        };
        if due {
            self.emit(Event::Wip(wip));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_sources_keep_the_names_subscribers_match_on() {
        let names: Vec<&str> = EventSource::ALL
            .into_iter()
            .map(EventSource::as_str)
            .collect();
        assert_eq!(
            names,
            [
                "bam",
                "cron",
                "fetch",
                "flow",
                "lease",
                "notify",
                "queue_cache",
                "registrar",
                "reindex",
                "supervise",
                "worker"
            ]
        );
    }
}

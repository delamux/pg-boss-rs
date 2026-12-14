//! What a client reports as it runs, for callers that subscribe.

use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant},
};

use serde_json::Value;
use tokio::sync::broadcast;

use crate::domain::{BamId, BamStatus, QueueName, Timestamp, WarningType, WorkerId};

/// Events buffered per subscriber; a slower one misses the oldest.
const CAPACITY: usize = 256;
/// Least time between two work-in-progress events.
pub(crate) const WIP_EVERY: Duration = Duration::from_secs(2);

/// Something a client did or ran into, as [`crate::PgBoss::events`] streams it.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Event {
    /// A background task failed; it carries on and tries again later.
    Error {
        /// The task: supervise, cron, flow, bam, notify, worker or registrar.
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
    receiver: broadcast::Receiver<Event>,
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
        self.receiver.recv().await.map_err(EventStreamError::from)
    }

    /// The next event if one is buffered, without waiting. `Ok(None)` when there is none yet.
    pub fn try_recv(&mut self) -> Result<Option<Event>, EventStreamError> {
        match self.receiver.try_recv() {
            Ok(event) => Ok(Some(event)),
            Err(broadcast::error::TryRecvError::Empty) => Ok(None),
            Err(broadcast::error::TryRecvError::Lagged(missed)) => {
                Err(EventStreamError::Lagged(missed))
            }
            Err(broadcast::error::TryRecvError::Closed) => Err(EventStreamError::Closed),
        }
    }

    /// Another subscription that starts with the events sent from now on.
    pub fn resubscribe(&self) -> Self {
        Self {
            receiver: self.receiver.resubscribe(),
        }
    }
}

impl From<broadcast::error::RecvError> for EventStreamError {
    fn from(error: broadcast::error::RecvError) -> Self {
        match error {
            broadcast::error::RecvError::Lagged(missed) => EventStreamError::Lagged(missed),
            broadcast::error::RecvError::Closed => EventStreamError::Closed,
        }
    }
}

/// The event channel and the worker progress it reports.
#[derive(Debug)]
pub(crate) struct EventBus {
    sender: broadcast::Sender<Event>,
    wip: Mutex<HashMap<WorkerId, WipData>>,
    wip_emitted: Mutex<Option<Instant>>,
    warned: Mutex<HashMap<String, Instant>>,
}

impl Default for EventBus {
    fn default() -> Self {
        Self {
            sender: broadcast::channel(CAPACITY).0,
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
        drop(self.sender.send(event));
    }

    /// Logs and emits a background failure.
    pub(crate) fn error(&self, source: &'static str, error: &dyn std::fmt::Display) {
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
        self.warned
            .lock()
            .map(|mut warned| {
                let due = warned.get(&subject).is_none_or(|at| at.elapsed() >= every);
                if due {
                    warned.insert(subject, Instant::now());
                }
                due
            })
            .unwrap_or(true)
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
        if let Ok(mut wip) = self.wip.lock() {
            wip.insert(id, entry);
        }
    }

    pub(crate) fn leave(&self, id: WorkerId) {
        if let Ok(mut wip) = self.wip.lock() {
            wip.remove(&id);
        }
    }

    /// Changes a loop's progress, then reports the workers with jobs in hand if it is time to.
    pub(crate) fn progress(&self, id: WorkerId, change: impl FnOnce(&mut WipData)) {
        if let Ok(mut wip) = self.wip.lock()
            && let Some(entry) = wip.get_mut(&id)
        {
            change(entry);
        }
        self.maybe_emit_wip();
    }

    pub(crate) fn wip(&self) -> Vec<WipData> {
        self.wip
            .lock()
            .map(|wip| wip.values().cloned().collect())
            .unwrap_or_default()
    }

    /// Reports the workers when any has jobs in hand and the last report is old enough.
    pub(crate) fn maybe_emit_wip(&self) {
        let wip = self.wip();
        if !wip.iter().any(|entry| entry.count > 0) {
            return;
        }
        let due = self
            .wip_emitted
            .lock()
            .map(|mut last| {
                let due = last.is_none_or(|at| at.elapsed() >= WIP_EVERY);
                if due {
                    *last = Some(Instant::now());
                }
                due
            })
            .unwrap_or_default();
        if due {
            self.emit(Event::Wip(wip));
        }
    }
}

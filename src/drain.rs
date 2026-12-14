//! Waiting for local workers to empty their queues.

use std::{collections::HashMap, sync::Mutex, time::Duration};

use crate::{
    Error, PgBoss,
    domain::{QueueName, WorkerId},
    rt::{self, Instant, Notify},
};

/// What a drain saw its workers do.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DrainResult {
    /// Jobs settled while draining, completed or failed.
    pub processed: u64,
    /// Of those, jobs that failed.
    pub failed: u64,
    /// Whether the timeout ended the drain before the workers went idle.
    pub timed_out: bool,
}

#[derive(Debug, Default)]
struct Board {
    epoch: u64,
    draining: usize,
    loops: HashMap<WorkerId, (QueueName, u64)>,
    settled: HashMap<QueueName, (u64, u64)>,
}

/// Where worker loops report idleness and settled jobs, for drains to read.
#[derive(Debug, Default)]
pub(crate) struct DrainBoard {
    board: Mutex<Board>,
    changed: Notify,
}

impl DrainBoard {
    fn with<T>(&self, read: impl FnOnce(&mut Board) -> T) -> Option<T> {
        self.board.lock().ok().map(|mut board| read(&mut board))
    }

    /// Registers a worker loop; it counts as busy until it reports an idle fetch.
    pub(crate) fn join(&self, queue: &QueueName) -> WorkerId {
        let key = WorkerId::random();
        self.with(|board| board.loops.insert(key, (queue.clone(), 0)));
        key
    }

    pub(crate) fn leave(&self, key: WorkerId) {
        self.with(|board| board.loops.remove(&key));
        self.changed.notify_waiters();
    }

    /// The drain round a fetch starting now belongs to.
    pub(crate) fn epoch(&self) -> u64 {
        self.with(|board| board.epoch).unwrap_or_default()
    }

    pub(crate) fn draining(&self) -> bool {
        self.with(|board| board.draining > 0).unwrap_or_default()
    }

    /// A fetch that started in `epoch` came back empty.
    pub(crate) fn idle(&self, key: WorkerId, epoch: u64) {
        self.with(|board| {
            if let Some((_, seen)) = board.loops.get_mut(&key) {
                *seen = epoch;
            }
        });
        self.changed.notify_waiters();
    }

    pub(crate) fn settled(&self, queue: &QueueName, count: u64, failed: u64) {
        self.with(|board| {
            let (processed, failures) = board.settled.entry(queue.clone()).or_default();
            *processed += count;
            *failures += failed;
        });
    }

    fn totals(&self, covers: &impl Fn(&QueueName) -> bool) -> (u64, u64) {
        self.with(|board| {
            board
                .settled
                .iter()
                .filter(|(queue, _)| covers(queue))
                .fold(
                    (0, 0),
                    |(processed, failed), (_, (p, f))| (processed + p, failed + f),
                )
        })
        .unwrap_or_default()
    }

    fn begin(&self) -> u64 {
        self.with(|board| {
            board.epoch += 1;
            board.draining += 1;
            board.epoch
        })
        .unwrap_or_default()
    }

    fn end(&self) {
        self.with(|board| board.draining = board.draining.saturating_sub(1));
    }

    fn all_idle(&self, epoch: u64, covers: &impl Fn(&QueueName) -> bool) -> bool {
        self.with(|board| {
            board
                .loops
                .values()
                .filter(|(queue, _)| covers(queue))
                .all(|(_, seen)| *seen >= epoch)
        })
        .unwrap_or(true)
    }

    /// One round: wakes the workers and waits until each covered loop has fetched nothing since.
    async fn round(
        &self,
        boss: &PgBoss,
        covers: &impl Fn(&QueueName) -> bool,
        deadline: Option<Instant>,
    ) -> bool {
        let epoch = self.begin();
        boss.wake_all_workers();
        let finished = loop {
            let changed = self.changed.notified();
            let mut changed = std::pin::pin!(changed);
            changed.as_mut().enable();
            if self.all_idle(epoch, covers) {
                break true;
            }
            match deadline {
                Some(deadline) => {
                    if rt::timeout_at(deadline, changed).await.is_err() {
                        break false;
                    }
                }
                None => changed.await,
            }
        };
        self.end();
        finished
    }
}

impl PgBoss {
    /// Waits until this client's workers find nothing left to fetch in `name`, or in every queue
    /// when `name` is None, releasing flow jobs as their parents finish. Counts what they settled.
    pub async fn drain(
        &self,
        name: Option<&str>,
        timeout: Option<Duration>,
    ) -> Result<DrainResult, Error> {
        let name = name.map(QueueName::try_from).transpose()?;
        if timeout.is_some_and(|timeout| timeout.is_zero()) {
            return Err(Error::InvalidOption {
                option: "timeout",
                rule: "must be more than 0",
            });
        }
        let covers = |queue: &QueueName| name.as_ref().is_none_or(|name| name == queue);
        let deadline = timeout.map(|timeout| Instant::now() + timeout);
        let board = self.drains();
        let mut result = DrainResult::default();
        loop {
            let (processed_before, failed_before) = board.totals(&covers);
            let finished = board.round(self, &covers, deadline).await;
            let (processed_after, failed_after) = board.totals(&covers);
            let processed = processed_after - processed_before;
            result.processed += processed;
            result.failed += failed_after - failed_before;
            if !finished {
                result.timed_out = true;
                return Ok(result);
            }
            if processed == 0 || self.resolve_flow().await? == 0 {
                return Ok(result);
            }
        }
    }
}

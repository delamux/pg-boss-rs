use std::time::Duration;

use super::{CircuitBreaker, GroupConcurrency, JobFilter, RateLimit, WorkerId};
use crate::Error;

const MIN_POLLING_INTERVAL: Duration = Duration::from_millis(500);
const DEFAULT_POLLING_INTERVAL: Duration = Duration::from_secs(2);
const DEFAULT_NOTIFY_POLLING_INTERVAL: Duration = Duration::from_secs(30);
/// Postgres holds the bound in milliseconds in a 32-bit integer.
const MAX_TRANSACTION_TIMEOUT: Duration = Duration::from_secs(2_147_483);

/// How a worker polls its queue and how many jobs it handles at once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkOptions {
    pub(crate) polling_interval: Duration,
    pub(crate) notify_polling_interval: Duration,
    pub(crate) batch_size: u32,
    pub(crate) local_concurrency: u32,
    pub(crate) heartbeat_refresh: Option<Duration>,
    pub(crate) burst_when_batch_full: bool,
    pub(crate) burst_when_ready_exceeds: Option<u32>,
    pub(crate) filter: JobFilter,
    pub(crate) local_group_concurrency: Option<GroupConcurrency>,
    pub(crate) transaction_timeout: Option<Duration>,
    pub(crate) rate_limit: Option<RateLimit>,
    pub(crate) circuit_breaker: Option<CircuitBreaker>,
}

impl Default for WorkOptions {
    fn default() -> Self {
        Self {
            polling_interval: DEFAULT_POLLING_INTERVAL,
            notify_polling_interval: DEFAULT_NOTIFY_POLLING_INTERVAL,
            batch_size: 1,
            local_concurrency: 1,
            heartbeat_refresh: None,
            burst_when_batch_full: false,
            burst_when_ready_exceeds: None,
            filter: JobFilter::default(),
            local_group_concurrency: None,
            transaction_timeout: None,
            rate_limit: None,
            circuit_breaker: None,
        }
    }
}

impl WorkOptions {
    /// Starts building work options.
    pub fn builder() -> WorkOptionsBuilder {
        WorkOptionsBuilder::default()
    }

    /// Delay before the next fetch, after one that returned `fetched` jobs, while the queue
    /// cache counts `ready` runnable jobs. A burst (no delay) only follows a full batch: a short
    /// one means the queue has likely caught up, whatever the cached count says.
    pub(crate) fn next_delay(&self, fetched: usize, notify_active: bool, ready: u32) -> Duration {
        let full = fetched >= self.batch_size as usize;
        let backlog = self
            .burst_when_ready_exceeds
            .is_some_and(|threshold| ready > threshold);
        let burst = full && (backlog || (self.burst_when_batch_full && self.batch_size > 1));
        match (burst, notify_active) {
            (true, _) => Duration::ZERO,
            (false, true) => self.notify_polling_interval,
            (false, false) => self.polling_interval,
        }
    }
}

/// Options of [`crate::PgBoss::off_work_with`]: which of the queue's workers to stop, and whether
/// to wait for their current batches. Defaults to every worker, waiting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OffWorkOptions {
    pub(crate) id: Option<WorkerId>,
    pub(crate) wait: bool,
}

impl OffWorkOptions {
    /// Stops only the workers of one `work` call, or one worker loop (an id from
    /// [`crate::WipData`]).
    #[must_use]
    pub fn worker(mut self, id: WorkerId) -> Self {
        self.id = Some(id);
        self
    }

    /// Returns once the workers are told to stop, without waiting for their current batches;
    /// [`crate::PgBoss::stop`] still waits for them.
    #[must_use]
    pub fn no_wait(mut self) -> Self {
        self.wait = false;
        self
    }
}

impl Default for OffWorkOptions {
    fn default() -> Self {
        Self {
            id: None,
            wait: true,
        }
    }
}

/// Builder for [`WorkOptions`].
#[derive(Debug, Clone, Default)]
pub struct WorkOptionsBuilder {
    polling_interval: Option<Duration>,
    notify_polling_interval: Option<Duration>,
    batch_size: Option<u32>,
    local_concurrency: Option<u32>,
    heartbeat_refresh: Option<Duration>,
    burst_when_batch_full: bool,
    burst_when_ready_exceeds: Option<u32>,
    filter: JobFilter,
    local_group_concurrency: Option<GroupConcurrency>,
    transaction_timeout: Option<Duration>,
    rate_limit: Option<RateLimit>,
    circuit_breaker: Option<CircuitBreaker>,
}

impl WorkOptionsBuilder {
    /// Starts at most so many jobs per period, across this worker's loops. See [`RateLimit`].
    pub fn rate_limit(mut self, limit: RateLimit) -> Self {
        self.rate_limit = Some(limit);
        self
    }

    /// Stops fetching while the jobs' service is unavailable, probing it now and then. See
    /// [`CircuitBreaker`]; off by default.
    pub fn circuit_breaker(mut self, breaker: CircuitBreaker) -> Self {
        self.circuit_breaker = Some(breaker);
        self
    }

    /// How often to fetch when no notification arrives. At least 500ms; defaults to 2s.
    pub fn polling_interval(mut self, interval: Duration) -> Self {
        self.polling_interval = Some(interval);
        self
    }

    /// Backstop polling while LISTEN/NOTIFY wakes the worker. Defaults to the larger of 30s and
    /// the polling interval.
    pub fn notify_polling_interval(mut self, interval: Duration) -> Self {
        self.notify_polling_interval = Some(interval);
        self
    }

    /// Jobs per fetch, all handed to the handler together. Defaults to 1.
    pub fn batch_size(mut self, size: u32) -> Self {
        self.batch_size = Some(size);
        self
    }

    /// Workers this call starts, each with its own fetch loop. Defaults to 1.
    pub fn local_concurrency(mut self, workers: u32) -> Self {
        self.local_concurrency = Some(workers);
        self
    }

    /// How often to refresh the heartbeat of running jobs. Defaults to half their heartbeat.
    pub fn heartbeat_refresh(mut self, interval: Duration) -> Self {
        self.heartbeat_refresh = Some(interval);
        self
    }

    /// Fetches again at once after a full batch, instead of waiting for the polling interval.
    pub fn burst_when_batch_full(mut self, burst: bool) -> Self {
        self.burst_when_batch_full = burst;
        self
    }

    /// Fetches again at once after a full batch while the queue holds more than this many
    /// runnable jobs, as the queue cache last counted them. At least 1.
    pub fn burst_when_ready_exceeds(mut self, ready: u32) -> Self {
        self.burst_when_ready_exceeds = Some(ready);
        self
    }

    /// Only works jobs with at least this priority.
    pub fn min_priority(mut self, priority: i32) -> Self {
        self.filter.min_priority = Some(priority);
        self
    }

    /// Only works jobs with at most this priority.
    pub fn max_priority(mut self, priority: i32) -> Self {
        self.filter.max_priority = Some(priority);
        self
    }

    /// Caps how many jobs of each group run at once across every client.
    pub fn group_concurrency(mut self, limits: GroupConcurrency) -> Self {
        self.filter.group_concurrency = Some(limits);
        self
    }

    /// Caps how many jobs of each group this call's workers run at once. Jobs fetched past the
    /// cap go back to the queue for another worker.
    pub fn local_group_concurrency(mut self, limits: GroupConcurrency) -> Self {
        self.local_group_concurrency = Some(limits);
        self
    }

    /// For transactional workers: how long the database lets the handler's transaction run before
    /// ending it. Zero removes the bound; defaults to the jobs' expiration plus 5s.
    pub fn transaction_timeout(mut self, timeout: Duration) -> Self {
        self.transaction_timeout = Some(timeout);
        self
    }

    /// Validates the options.
    pub fn build(self) -> Result<WorkOptions, Error> {
        self.filter.validate()?;
        if self
            .transaction_timeout
            .is_some_and(|timeout| timeout > MAX_TRANSACTION_TIMEOUT)
        {
            return Err(Error::InvalidOption {
                option: "transaction_timeout",
                rule: "must be at most 2147483s",
            });
        }
        let polling_interval = self.polling_interval.unwrap_or(DEFAULT_POLLING_INTERVAL);
        let rule = |option, rule| Error::InvalidOption { option, rule };
        if polling_interval < MIN_POLLING_INTERVAL {
            return Err(rule(
                "polling_interval",
                "must be at least 500ms",
            ));
        }
        let notify_polling_interval = self
            .notify_polling_interval
            .map(|interval| {
                Some(interval)
                    .filter(|interval| *interval >= polling_interval)
                    .ok_or(rule(
                        "notify_polling_interval",
                        "must be at least the polling interval",
                    ))
            })
            .transpose()?
            .unwrap_or_else(|| DEFAULT_NOTIFY_POLLING_INTERVAL.max(polling_interval));
        let batch_size = self.batch_size.unwrap_or(1);
        let local_concurrency = self.local_concurrency.unwrap_or(1);
        if batch_size == 0 {
            return Err(rule("batch_size", "must be at least 1"));
        }
        if local_concurrency == 0 {
            return Err(rule(
                "local_concurrency",
                "must be at least 1",
            ));
        }
        if self.burst_when_ready_exceeds == Some(0) {
            return Err(rule(
                "burst_when_ready_exceeds",
                "must be at least 1",
            ));
        }
        if self
            .heartbeat_refresh
            .is_some_and(|interval| interval.is_zero())
        {
            return Err(rule(
                "heartbeat_refresh",
                "must be more than 0",
            ));
        }
        Ok(WorkOptions {
            polling_interval,
            notify_polling_interval,
            batch_size,
            local_concurrency,
            heartbeat_refresh: self.heartbeat_refresh,
            burst_when_batch_full: self.burst_when_batch_full,
            burst_when_ready_exceeds: self.burst_when_ready_exceeds,
            filter: self.filter,
            local_group_concurrency: self.local_group_concurrency,
            transaction_timeout: self.transaction_timeout,
            rate_limit: self.rate_limit,
            circuit_breaker: self.circuit_breaker,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn off_work_stops_every_worker_and_waits_by_default() {
        let options = OffWorkOptions::default();
        assert_eq!(options.id, None);
        assert!(options.wait);
    }

    #[test]
    fn off_work_can_stop_one_worker_without_waiting() {
        let id = WorkerId::random();
        let options = OffWorkOptions::default().worker(id).no_wait();
        assert_eq!(options.id, Some(id));
        assert!(!options.wait);
    }

    #[test]
    fn defaults_match_upstream() {
        let options = WorkOptions::builder().build().unwrap();
        assert_eq!(options, WorkOptions::default());
        assert_eq!(
            options.notify_polling_interval,
            Duration::from_secs(30)
        );
    }

    #[test]
    fn rejects_fast_polling() {
        let result = WorkOptions::builder()
            .polling_interval(Duration::from_millis(100))
            .build();
        assert!(matches!(
            result,
            Err(Error::InvalidOption {
                option: "polling_interval",
                ..
            })
        ));
    }

    #[test]
    fn notify_polling_never_undercuts_polling() {
        let slow = WorkOptions::builder()
            .polling_interval(Duration::from_secs(60))
            .build()
            .unwrap();
        assert_eq!(
            slow.notify_polling_interval,
            Duration::from_secs(60)
        );
        let bad = WorkOptions::builder()
            .polling_interval(Duration::from_secs(5))
            .notify_polling_interval(Duration::from_secs(1))
            .build();
        assert!(matches!(
            bad,
            Err(Error::InvalidOption {
                option: "notify_polling_interval",
                ..
            })
        ));
    }

    #[test]
    fn bursts_only_after_a_full_batch() {
        let options = WorkOptions::builder()
            .batch_size(5)
            .burst_when_batch_full(true)
            .build()
            .unwrap();
        assert_eq!(
            options.next_delay(5, false, 0),
            Duration::ZERO
        );
        assert_eq!(
            options.next_delay(4, false, 0),
            Duration::from_secs(2)
        );
        assert_eq!(
            options.next_delay(4, true, 0),
            Duration::from_secs(30)
        );
    }

    #[test]
    fn bursts_while_the_backlog_exceeds_the_threshold() {
        let options = WorkOptions::builder()
            .burst_when_ready_exceeds(10)
            .build()
            .unwrap();
        assert_eq!(
            options.next_delay(1, false, 11),
            Duration::ZERO
        );
        assert_eq!(
            options.next_delay(1, false, 10),
            Duration::from_secs(2)
        );
        assert_eq!(
            options.next_delay(0, false, 50),
            Duration::from_secs(2)
        );
    }

    #[test]
    fn rejects_a_zero_backlog_threshold() {
        let result = WorkOptions::builder().burst_when_ready_exceeds(0).build();
        assert!(matches!(
            result,
            Err(Error::InvalidOption {
                option: "burst_when_ready_exceeds",
                ..
            })
        ));
    }
}

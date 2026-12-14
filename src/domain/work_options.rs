use std::time::Duration;

use super::{GroupConcurrency, JobFilter};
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
    pub(crate) filter: JobFilter,
    pub(crate) local_group_concurrency: Option<GroupConcurrency>,
    pub(crate) transaction_timeout: Option<Duration>,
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
            filter: JobFilter::default(),
            local_group_concurrency: None,
            transaction_timeout: None,
        }
    }
}

impl WorkOptions {
    /// Starts building work options.
    pub fn builder() -> WorkOptionsBuilder {
        WorkOptionsBuilder::default()
    }

    /// Delay before the next fetch, after one that returned `fetched` jobs.
    pub(crate) fn next_delay(&self, fetched: usize, notify_active: bool) -> Duration {
        let full = fetched >= self.batch_size as usize;
        let burst = full && self.burst_when_batch_full && self.batch_size > 1;
        match (burst, notify_active) {
            (true, _) => Duration::ZERO,
            (false, true) => self.notify_polling_interval,
            (false, false) => self.polling_interval,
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
    filter: JobFilter,
    local_group_concurrency: Option<GroupConcurrency>,
    transaction_timeout: Option<Duration>,
}

impl WorkOptionsBuilder {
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
            filter: self.filter,
            local_group_concurrency: self.local_group_concurrency,
            transaction_timeout: self.transaction_timeout,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
            options.next_delay(5, false),
            Duration::ZERO
        );
        assert_eq!(
            options.next_delay(4, false),
            Duration::from_secs(2)
        );
        assert_eq!(
            options.next_delay(4, true),
            Duration::from_secs(30)
        );
    }
}

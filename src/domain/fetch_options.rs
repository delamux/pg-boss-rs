use super::GroupConcurrency;
use crate::Error;

/// How many jobs a fetch claims, and which ones.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchOptions {
    pub(crate) batch_size: u32,
    pub(crate) ignore_start_after: bool,
    pub(crate) filter: JobFilter,
}

/// Which waiting jobs a fetch may claim, beyond the queue's own rules.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct JobFilter {
    pub(crate) min_priority: Option<i32>,
    pub(crate) max_priority: Option<i32>,
    pub(crate) group_concurrency: Option<GroupConcurrency>,
    pub(crate) ignore_groups: Vec<String>,
}

impl JobFilter {
    pub(crate) fn validate(&self) -> Result<(), Error> {
        match (self.min_priority, self.max_priority) {
            (Some(min), Some(max)) if min > max => Err(Error::InvalidOption {
                option: "min_priority",
                rule: "must not exceed max_priority",
            }),
            _ => Ok(()),
        }
    }
}

impl Default for FetchOptions {
    fn default() -> Self {
        Self {
            batch_size: 1,
            ignore_start_after: false,
            filter: JobFilter::default(),
        }
    }
}

impl FetchOptions {
    /// Starts building fetch options.
    pub fn builder() -> FetchOptionsBuilder {
        FetchOptionsBuilder::default()
    }
}

/// Builder for [`FetchOptions`].
#[derive(Debug, Clone, Default)]
pub struct FetchOptionsBuilder {
    options: FetchOptions,
}

impl FetchOptionsBuilder {
    /// Most jobs to claim. Defaults to 1.
    pub fn batch_size(mut self, size: u32) -> Self {
        self.options.batch_size = size;
        self
    }

    /// Also claims jobs whose start time has not come yet.
    pub fn ignore_start_after(mut self, ignore: bool) -> Self {
        self.options.ignore_start_after = ignore;
        self
    }

    /// Only claims jobs with at least this priority.
    pub fn min_priority(mut self, priority: i32) -> Self {
        self.options.filter.min_priority = Some(priority);
        self
    }

    /// Only claims jobs with at most this priority.
    pub fn max_priority(mut self, priority: i32) -> Self {
        self.options.filter.max_priority = Some(priority);
        self
    }

    /// Caps how many jobs of each group run at once across every client.
    pub fn group_concurrency(mut self, limits: GroupConcurrency) -> Self {
        self.options.filter.group_concurrency = Some(limits);
        self
    }

    /// Skips jobs of these groups.
    pub fn ignore_groups<I, S>(mut self, groups: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.options.filter.ignore_groups = groups.into_iter().map(Into::into).collect();
        self
    }

    /// Validates the options.
    pub fn build(self) -> Result<FetchOptions, Error> {
        self.options.filter.validate()?;
        Some(self.options)
            .filter(|options| options.batch_size >= 1)
            .ok_or(Error::InvalidOption {
                option: "batch_size",
                rule: "must be at least 1",
            })
    }
}

/// Seconds until the next throttle slot opens, as pg-boss computes it for debounced sends.
pub(crate) fn debounce_delay_seconds(slot_seconds: u64, now_millis: i64) -> u64 {
    let slot_millis = i64::try_from(slot_seconds.saturating_mul(1000))
        .unwrap_or(i64::MAX)
        .max(1);
    let elapsed_seconds =
        u64::try_from(now_millis.rem_euclid(slot_millis) / 1000).unwrap_or_default();
    let until_next = Some(slot_seconds.saturating_sub(elapsed_seconds))
        .filter(|seconds| *seconds > 0)
        .unwrap_or(1);
    until_next + u64::from(slot_seconds > 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_claim_one_ready_job() {
        assert_eq!(
            FetchOptions::builder().build().unwrap(),
            FetchOptions::default()
        );
    }

    #[test]
    fn rejects_an_empty_batch() {
        assert!(matches!(
            FetchOptions::builder().batch_size(0).build(),
            Err(Error::InvalidOption {
                option: "batch_size",
                ..
            })
        ));
    }

    #[test]
    fn debounce_waits_for_the_next_slot_plus_one_second() {
        assert_eq!(
            debounce_delay_seconds(60, 60_000 * 10 + 15_000),
            46
        );
        assert_eq!(
            debounce_delay_seconds(60, 60_000 * 10),
            61
        );
    }

    #[test]
    fn debounce_never_starts_at_zero() {
        assert_eq!(debounce_delay_seconds(1, 5_999), 1);
    }
}

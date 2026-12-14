use serde_json::Value;

use super::JobId;
use crate::Error;

const DEFAULT_LIMIT: u32 = 1000;
const MAX_LIMIT: u32 = 100_000;

/// Filters for listing a queue's jobs, oldest first. Every filter is optional.
#[derive(Debug, Clone, PartialEq)]
pub struct FindJobs {
    pub(crate) id: Option<JobId>,
    pub(crate) key: Option<String>,
    pub(crate) data: Option<Value>,
    pub(crate) queued: bool,
    pub(crate) after: Option<JobId>,
    pub(crate) limit: u32,
}

impl Default for FindJobs {
    fn default() -> Self {
        Self {
            id: None,
            key: None,
            data: None,
            queued: false,
            after: None,
            limit: DEFAULT_LIMIT,
        }
    }
}

impl FindJobs {
    /// Starts building filters.
    pub fn builder() -> FindJobsBuilder {
        FindJobsBuilder::default()
    }
}

/// Builder for [`FindJobs`].
#[derive(Debug, Clone, Default)]
pub struct FindJobsBuilder {
    filters: FindJobs,
}

impl FindJobsBuilder {
    /// Only the job with this id.
    pub fn id(mut self, id: JobId) -> Self {
        self.filters.id = Some(id);
        self
    }

    /// Only jobs with this singleton key.
    pub fn key(mut self, key: impl Into<String>) -> Self {
        self.filters.key = Some(key.into());
        self
    }

    /// Only jobs whose payload contains this JSON.
    pub fn data(mut self, data: Value) -> Self {
        self.filters.data = Some(data);
        self
    }

    /// Only jobs that have not started.
    pub fn queued(mut self, queued: bool) -> Self {
        self.filters.queued = queued;
        self
    }

    /// Continues a listing after this job.
    pub fn after(mut self, id: JobId) -> Self {
        self.filters.after = Some(id);
        self
    }

    /// Most jobs to return, between 1 and 100000. Defaults to 1000.
    pub fn limit(mut self, limit: u32) -> Self {
        self.filters.limit = limit;
        self
    }

    /// Validates the filters.
    pub fn build(self) -> Result<FindJobs, Error> {
        Some(self.filters)
            .filter(|filters| (1..=MAX_LIMIT).contains(&filters.limit))
            .ok_or(Error::InvalidOption {
                option: "limit",
                rule: "must be between 1 and 100000",
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_limits_out_of_range() {
        assert!(FindJobs::builder().limit(0).build().is_err());
        assert!(FindJobs::builder().limit(100_001).build().is_err());
        assert_eq!(
            FindJobs::builder().build().unwrap().limit,
            1000
        );
    }
}

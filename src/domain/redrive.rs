use chrono::{DateTime, Utc};
use serde_json::Value;
use uuid::Uuid;

use super::QueueName;
use crate::Error;

const DEFAULT_LIMIT: u32 = 1000;
const MAX_PREVIEW_LIMIT: u32 = 100_000;

/// Which dead-lettered jobs a redrive moves, and where. Every filter is optional.
#[derive(Debug, Clone, PartialEq)]
pub struct RedriveOptions {
    pub(crate) destination: Option<QueueName>,
    pub(crate) source: Option<QueueName>,
    pub(crate) data: Option<Value>,
    pub(crate) created_before: Option<DateTime<Utc>>,
    pub(crate) ids: Option<Vec<Uuid>>,
    pub(crate) limit: u32,
}

impl Default for RedriveOptions {
    fn default() -> Self {
        Self {
            destination: None,
            source: None,
            data: None,
            created_before: None,
            ids: None,
            limit: DEFAULT_LIMIT,
        }
    }
}

impl RedriveOptions {
    /// Starts building options.
    pub fn builder() -> RedriveOptionsBuilder {
        RedriveOptionsBuilder::default()
    }
}

/// Builder for [`RedriveOptions`].
#[derive(Debug, Clone, Default)]
pub struct RedriveOptionsBuilder {
    destination: Option<String>,
    source: Option<String>,
    data: Option<Value>,
    created_before: Option<DateTime<Utc>>,
    ids: Option<Vec<Uuid>>,
    limit: Option<u32>,
}

impl RedriveOptionsBuilder {
    /// Moves jobs here instead of to the queue each came from. Jobs with no recorded source move
    /// only when this is set.
    pub fn destination(mut self, queue: impl Into<String>) -> Self {
        self.destination = Some(queue.into());
        self
    }

    /// Only jobs that came from this queue.
    pub fn source(mut self, queue: impl Into<String>) -> Self {
        self.source = Some(queue.into());
        self
    }

    /// Only jobs whose payload contains this JSON object.
    pub fn data(mut self, data: Value) -> Self {
        self.data = Some(data);
        self
    }

    /// Only jobs dead-lettered before this time.
    pub fn created_before(mut self, instant: DateTime<Utc>) -> Self {
        self.created_before = Some(instant);
        self
    }

    /// Only these jobs, by their id in the dead letter queue.
    pub fn ids(mut self, ids: Vec<Uuid>) -> Self {
        self.ids = Some(ids);
        self
    }

    /// Most jobs to move, or to read per kind in a preview. Defaults to 1000.
    pub fn limit(mut self, limit: u32) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Validates the options.
    pub fn build(self) -> Result<RedriveOptions, Error> {
        let queue = |name: Option<String>| name.map(QueueName::try_from).transpose();
        let data = self
            .data
            .map(|data| {
                Some(data)
                    .filter(Value::is_object)
                    .ok_or(Error::InvalidOption {
                        option: "data",
                        rule: "must be a JSON object",
                    })
            })
            .transpose()?;
        let limit = self.limit.unwrap_or(DEFAULT_LIMIT);
        if limit == 0 {
            return Err(Error::InvalidOption {
                option: "limit",
                rule: "must be at least 1",
            });
        }
        Ok(RedriveOptions {
            destination: queue(self.destination)?,
            source: queue(self.source)?,
            data,
            created_before: self.created_before,
            ids: self.ids,
            limit,
        })
    }
}

impl RedriveOptions {
    pub(crate) fn preview_limit(&self) -> Result<u32, Error> {
        Some(self.limit)
            .filter(|limit| *limit <= MAX_PREVIEW_LIMIT)
            .ok_or(Error::InvalidOption {
                option: "limit",
                rule: "must be between 1 and 100000",
            })
    }
}

/// Where a redrive would send the jobs it reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedrivePreview {
    /// Every matching job read, routable or not.
    pub total: usize,
    /// Destination queues and how many jobs would go to each, most first.
    pub destinations: Vec<(String, usize)>,
    /// Matching jobs with nowhere to go.
    pub unroutable: usize,
}

impl FromIterator<Option<String>> for RedrivePreview {
    fn from_iter<I: IntoIterator<Item = Option<String>>>(rows: I) -> Self {
        let mut counts = std::collections::BTreeMap::<String, usize>::new();
        let mut total = 0;
        let mut unroutable = 0;
        for destination in rows {
            total += 1;
            match destination {
                Some(name) => *counts.entry(name).or_default() += 1,
                None => unroutable += 1,
            }
        }
        let mut destinations: Vec<(String, usize)> = counts.into_iter().collect();
        destinations.sort_by(|(a_name, a_count), (b_name, b_count)| {
            b_count.cmp(a_count).then(a_name.cmp(b_name))
        });
        Self {
            total,
            destinations,
            unroutable,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preview_counts_most_first_then_by_name() {
        let preview: RedrivePreview = [Some("b"), None, Some("a"), Some("b"), Some("c")]
            .into_iter()
            .map(|name| name.map(String::from))
            .collect();
        assert_eq!(preview.total, 5);
        assert_eq!(preview.unroutable, 1);
        assert_eq!(
            preview.destinations,
            vec![("b".into(), 2), ("a".into(), 1), ("c".into(), 1)]
        );
    }

    #[test]
    fn rejects_non_object_data_and_zero_limit() {
        assert!(
            RedriveOptions::builder()
                .data(Value::from(3))
                .build()
                .is_err()
        );
        assert!(RedriveOptions::builder().limit(0).build().is_err());
    }
}

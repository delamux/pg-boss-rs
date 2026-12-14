use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::{Backoff, QueueName, QueueSettings, queue_options::validate};
use crate::Error;

/// When a job becomes available to workers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartAfter {
    /// At this instant.
    At(DateTime<Utc>),
    /// After this delay from now, measured by the database clock.
    Delay(Duration),
}

/// Groups jobs so a worker can limit how many of each group run at once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobGroup {
    pub(crate) id: String,
    pub(crate) tier: Option<String>,
}

impl JobGroup {
    /// A group with no tier.
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            tier: None,
        }
    }

    /// A group in a tier, whose concurrency limit the worker may set apart.
    pub fn with_tier(id: impl Into<String>, tier: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            tier: Some(tier.into()),
        }
    }
}

/// Throttling of a job: at most one job per slot of `seconds`, per singleton key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Throttle {
    pub(crate) seconds: u64,
    pub(crate) next_slot: bool,
}

/// Settings for one job. Every unset value falls back to its queue's setting.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SendOptions {
    pub(crate) id: Option<Uuid>,
    pub(crate) priority: Option<i32>,
    pub(crate) start_after: Option<StartAfter>,
    pub(crate) singleton_key: Option<String>,
    pub(crate) throttle: Option<Throttle>,
    pub(crate) group: Option<JobGroup>,
    pub(crate) settings: QueueSettings,
}

impl SendOptions {
    /// Starts building send options.
    pub fn builder() -> SendOptionsBuilder {
        SendOptionsBuilder::default()
    }
}

/// Builder for [`SendOptions`].
#[derive(Debug, Clone, Default)]
pub struct SendOptionsBuilder {
    options: SendOptions,
    dead_letter: Option<String>,
}

impl SendOptionsBuilder {
    /// Id for the job. Generated when unset.
    pub fn id(mut self, id: Uuid) -> Self {
        self.options.id = Some(id);
        self
    }

    /// Higher numbers are fetched first. Defaults to 0.
    pub fn priority(mut self, priority: i32) -> Self {
        self.options.priority = Some(priority);
        self
    }

    /// When the job becomes available. Defaults to now.
    pub fn start_after(mut self, start_after: StartAfter) -> Self {
        self.options.start_after = Some(start_after);
        self
    }

    /// Key for the queue policy and for throttling.
    pub fn singleton_key(mut self, key: impl Into<String>) -> Self {
        self.options.singleton_key = Some(key.into());
        self
    }

    /// Accepts at most one job per slot of this length. Sub-second parts are ignored.
    pub fn singleton(mut self, slot: Duration) -> Self {
        self.options.throttle = Some(Throttle {
            seconds: slot.as_secs(),
            next_slot: false,
        });
        self
    }

    /// Like [`SendOptionsBuilder::singleton`], but a job its slot refuses is sent for the next
    /// slot instead of dropped (upstream `singletonNextSlot`).
    pub fn singleton_next_slot(mut self, slot: Duration) -> Self {
        self.options.throttle = Some(Throttle {
            seconds: slot.as_secs(),
            next_slot: true,
        });
        self
    }

    /// Group of the job.
    pub fn group(mut self, group: JobGroup) -> Self {
        self.options.group = Some(group);
        self
    }

    /// See [`crate::QueueOptionsBuilder::retry_limit`].
    pub fn retry_limit(mut self, limit: u32) -> Self {
        self.options.settings.retry_limit = Some(limit);
        self
    }

    /// See [`crate::QueueOptionsBuilder::retry_delay`].
    pub fn retry_delay(mut self, delay: Duration) -> Self {
        self.options.settings.retry_delay = Some(delay);
        self
    }

    /// See [`crate::QueueOptionsBuilder::backoff`].
    pub fn backoff(mut self, backoff: Backoff) -> Self {
        self.options.settings.backoff = Some(backoff);
        self
    }

    /// See [`crate::QueueOptionsBuilder::expire_in`].
    pub fn expire_in(mut self, duration: Duration) -> Self {
        self.options.settings.expire_in = Some(duration);
        self
    }

    /// See [`crate::QueueOptionsBuilder::retention`].
    pub fn retention(mut self, duration: Duration) -> Self {
        self.options.settings.retention = Some(duration);
        self
    }

    /// See [`crate::QueueOptionsBuilder::delete_after`].
    pub fn delete_after(mut self, duration: Duration) -> Self {
        self.options.settings.delete_after = Some(duration);
        self
    }

    /// See [`crate::QueueOptionsBuilder::heartbeat`].
    pub fn heartbeat(mut self, interval: Duration) -> Self {
        self.options.settings.heartbeat = Some(interval);
        self
    }

    /// Dead letter queue for this job, instead of its queue's.
    pub fn dead_letter(mut self, queue: impl Into<String>) -> Self {
        self.dead_letter = Some(queue.into());
        self
    }

    /// Validates the options.
    pub fn build(mut self) -> Result<SendOptions, Error> {
        self.options.settings.dead_letter =
            self.dead_letter.map(QueueName::try_from).transpose()?;
        validate(&self.options.settings)?;
        let zero_slot = self
            .options
            .throttle
            .is_some_and(|throttle| throttle.seconds == 0);
        if zero_slot {
            return Err(Error::InvalidOption {
                option: "singleton",
                rule: "must be at least 1 second",
            });
        }
        Ok(self.options)
    }
}

impl SendOptions {
    pub(crate) fn throttled(
        mut self,
        slot: Duration,
        key: Option<String>,
        next_slot: bool,
    ) -> Result<Self, Error> {
        let seconds =
            Some(slot.as_secs())
                .filter(|seconds| *seconds > 0)
                .ok_or(Error::InvalidOption {
                    option: "singleton",
                    rule: "must be at least 1 second",
                })?;
        self.throttle = Some(Throttle { seconds, next_slot });
        self.singleton_key = key;
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_leave_everything_to_the_queue() {
        assert_eq!(
            SendOptions::builder().build().unwrap(),
            SendOptions::default()
        );
    }

    #[test]
    fn rejects_a_zero_singleton_slot() {
        let result = SendOptions::builder()
            .singleton(Duration::from_millis(400))
            .build();
        assert!(matches!(
            result,
            Err(Error::InvalidOption {
                option: "singleton",
                ..
            })
        ));
    }

    #[test]
    fn reuses_queue_validation_rules() {
        let result = SendOptions::builder().expire_in(Duration::ZERO).build();
        assert!(matches!(
            result,
            Err(Error::InvalidOption {
                option: "expire_in",
                ..
            })
        ));
    }

    #[test]
    fn throttled_sets_key_and_slot() {
        let options = SendOptions::default()
            .throttled(
                Duration::from_secs(60),
                Some("k".into()),
                true,
            )
            .unwrap();
        assert_eq!(
            options.singleton_key.as_deref(),
            Some("k")
        );
        assert_eq!(
            options.throttle,
            Some(Throttle {
                seconds: 60,
                next_slot: true
            })
        );
    }
}

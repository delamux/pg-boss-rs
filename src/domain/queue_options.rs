use std::time::Duration;

use super::{Backoff, Patch, QueueName, QueuePolicy};
use crate::Error;

const MIN_EXPIRE: Duration = Duration::from_secs(1);
const MIN_RETENTION: Duration = Duration::from_secs(1);
const MIN_HEARTBEAT: Duration = Duration::from_secs(10);
const MAX_SECONDS: u64 = i32::MAX as u64;

/// Settings for a new queue. Every unset value falls back to the pg-boss default.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueueOptions {
    policy: QueuePolicy,
    partition: bool,
    settings: QueueSettings,
}

/// Changes to an existing queue. Policy and partitioning cannot change after creation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UpdateQueueOptions {
    settings: QueueSettings,
    dead_letter: Patch<QueueName>,
    heartbeat: Patch<Duration>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct QueueSettings {
    pub(crate) retry_limit: Option<u32>,
    pub(crate) retry_delay: Option<Duration>,
    pub(crate) backoff: Option<Backoff>,
    pub(crate) expire_in: Option<Duration>,
    pub(crate) retention: Option<Duration>,
    pub(crate) delete_after: Option<Duration>,
    pub(crate) warning_queue_size: Option<u32>,
    pub(crate) notify: Option<bool>,
    pub(crate) dead_letter: Option<QueueName>,
    pub(crate) heartbeat: Option<Duration>,
}

impl QueueOptions {
    /// Starts building queue options.
    pub fn builder() -> QueueOptionsBuilder {
        QueueOptionsBuilder::default()
    }

    pub(crate) fn policy(&self) -> QueuePolicy {
        self.policy
    }

    pub(crate) fn partition(&self) -> bool {
        self.partition
    }

    pub(crate) fn settings(&self) -> &QueueSettings {
        &self.settings
    }
}

impl UpdateQueueOptions {
    /// Starts building queue changes.
    pub fn builder() -> UpdateQueueOptionsBuilder {
        UpdateQueueOptionsBuilder::default()
    }

    pub(crate) fn settings(&self) -> &QueueSettings {
        &self.settings
    }

    pub(crate) fn dead_letter(&self) -> Patch<&QueueName> {
        self.dead_letter.as_ref()
    }

    pub(crate) fn heartbeat(&self) -> Patch<&Duration> {
        self.heartbeat.as_ref()
    }

    fn is_empty(&self) -> bool {
        self.settings == QueueSettings::default()
            && self.dead_letter.is_keep()
            && self.heartbeat.is_keep()
    }
}

/// Builder for [`QueueOptions`].
#[derive(Debug, Clone, Default)]
pub struct QueueOptionsBuilder {
    options: QueueOptions,
    dead_letter: Option<String>,
}

impl QueueOptionsBuilder {
    /// Policy that limits the jobs this queue holds. Defaults to [`QueuePolicy::Standard`].
    pub fn policy(mut self, policy: QueuePolicy) -> Self {
        self.options.policy = policy;
        self
    }

    /// Gives the queue its own job table. Defaults to `false`.
    pub fn partition(mut self, partition: bool) -> Self {
        self.options.partition = partition;
        self
    }

    /// Queue that receives jobs which fail with no retries left. It must already exist.
    pub fn dead_letter(mut self, queue: impl Into<String>) -> Self {
        self.dead_letter = Some(queue.into());
        self
    }

    /// How many times a failed job is retried. Defaults to 2.
    pub fn retry_limit(mut self, limit: u32) -> Self {
        self.options.settings.retry_limit = Some(limit);
        self
    }

    /// Delay before a failed job is retried. Defaults to no delay.
    pub fn retry_delay(mut self, delay: Duration) -> Self {
        self.options.settings.retry_delay = Some(delay);
        self
    }

    /// How the retry delay grows. Defaults to [`Backoff::Fixed`].
    pub fn backoff(mut self, backoff: Backoff) -> Self {
        self.options.settings.backoff = Some(backoff);
        self
    }

    /// How long a worker may hold a job before it expires. At least 1 second; defaults to 15 minutes.
    pub fn expire_in(mut self, duration: Duration) -> Self {
        self.options.settings.expire_in = Some(duration);
        self
    }

    /// How long a job may wait in the queue before it is deleted. At least 1 second; defaults to 14 days.
    pub fn retention(mut self, duration: Duration) -> Self {
        self.options.settings.retention = Some(duration);
        self
    }

    /// How long a finished job is kept. Zero keeps it forever; defaults to 7 days.
    pub fn delete_after(mut self, duration: Duration) -> Self {
        self.options.settings.delete_after = Some(duration);
        self
    }

    /// Queue size that raises a warning. At least 1.
    pub fn warning_queue_size(mut self, size: u32) -> Self {
        self.options.settings.warning_queue_size = Some(size);
        self
    }

    /// Whether new jobs wake workers through LISTEN/NOTIFY. Defaults to `false`.
    pub fn notify(mut self, notify: bool) -> Self {
        self.options.settings.notify = Some(notify);
        self
    }

    /// How often an active job must report it is alive. At least 10 seconds; off by default.
    pub fn heartbeat(mut self, interval: Duration) -> Self {
        self.options.settings.heartbeat = Some(interval);
        self
    }

    /// Validates the options.
    pub fn build(mut self) -> Result<QueueOptions, Error> {
        self.options.settings.dead_letter =
            self.dead_letter.map(QueueName::try_from).transpose()?;
        validate(&self.options.settings)?;
        Ok(self.options)
    }
}

/// Builder for [`UpdateQueueOptions`].
#[derive(Debug, Clone, Default)]
pub struct UpdateQueueOptionsBuilder {
    options: UpdateQueueOptions,
    dead_letter: Patch<String>,
}

impl UpdateQueueOptionsBuilder {
    /// Sets the dead letter queue.
    pub fn dead_letter(mut self, queue: impl Into<String>) -> Self {
        self.dead_letter = Patch::Set(queue.into());
        self
    }

    /// Removes the dead letter queue.
    pub fn clear_dead_letter(mut self) -> Self {
        self.dead_letter = Patch::Clear;
        self
    }

    /// See [`QueueOptionsBuilder::retry_limit`].
    pub fn retry_limit(mut self, limit: u32) -> Self {
        self.options.settings.retry_limit = Some(limit);
        self
    }

    /// See [`QueueOptionsBuilder::retry_delay`].
    pub fn retry_delay(mut self, delay: Duration) -> Self {
        self.options.settings.retry_delay = Some(delay);
        self
    }

    /// See [`QueueOptionsBuilder::backoff`].
    pub fn backoff(mut self, backoff: Backoff) -> Self {
        self.options.settings.backoff = Some(backoff);
        self
    }

    /// See [`QueueOptionsBuilder::expire_in`].
    pub fn expire_in(mut self, duration: Duration) -> Self {
        self.options.settings.expire_in = Some(duration);
        self
    }

    /// See [`QueueOptionsBuilder::retention`].
    pub fn retention(mut self, duration: Duration) -> Self {
        self.options.settings.retention = Some(duration);
        self
    }

    /// See [`QueueOptionsBuilder::delete_after`].
    pub fn delete_after(mut self, duration: Duration) -> Self {
        self.options.settings.delete_after = Some(duration);
        self
    }

    /// See [`QueueOptionsBuilder::warning_queue_size`].
    pub fn warning_queue_size(mut self, size: u32) -> Self {
        self.options.settings.warning_queue_size = Some(size);
        self
    }

    /// See [`QueueOptionsBuilder::notify`].
    pub fn notify(mut self, notify: bool) -> Self {
        self.options.settings.notify = Some(notify);
        self
    }

    /// Sets the heartbeat interval.
    pub fn heartbeat(mut self, interval: Duration) -> Self {
        self.options.heartbeat = Patch::Set(interval);
        self
    }

    /// Turns heartbeats off.
    pub fn clear_heartbeat(mut self) -> Self {
        self.options.heartbeat = Patch::Clear;
        self
    }

    /// Validates the changes. Fails when there is nothing to change.
    pub fn build(mut self) -> Result<UpdateQueueOptions, Error> {
        self.options.dead_letter = match self.dead_letter {
            Patch::Keep => Patch::Keep,
            Patch::Clear => Patch::Clear,
            Patch::Set(name) => Patch::Set(QueueName::try_from(name)?),
        };
        if let Patch::Set(interval) = self.options.heartbeat {
            at_least(
                "heartbeat",
                interval,
                MIN_HEARTBEAT,
                "must be at least 10 seconds",
            )?;
        }
        validate(&self.options.settings)?;
        Some(self.options)
            .filter(|options| !options.is_empty())
            .ok_or(Error::InvalidOption {
                option: "update",
                rule: "no properties found to update",
            })
    }
}

pub(crate) fn validate(settings: &QueueSettings) -> Result<(), Error> {
    let durations = [
        ("retry_delay", settings.retry_delay),
        ("expire_in", settings.expire_in),
        ("retention", settings.retention),
        ("delete_after", settings.delete_after),
        ("heartbeat", settings.heartbeat),
        (
            "backoff",
            settings.backoff.and_then(Backoff::max_delay),
        ),
    ];
    durations
        .into_iter()
        .filter_map(|(option, duration)| duration.map(|value| (option, value)))
        .try_for_each(|(option, value)| fits_in_seconds(option, value))?;
    settings.expire_in.map_or(Ok(()), |value| {
        at_least(
            "expire_in",
            value,
            MIN_EXPIRE,
            "must be at least 1 second",
        )
    })?;
    settings.retention.map_or(Ok(()), |value| {
        at_least(
            "retention",
            value,
            MIN_RETENTION,
            "must be at least 1 second",
        )
    })?;
    settings.heartbeat.map_or(Ok(()), |value| {
        at_least(
            "heartbeat",
            value,
            MIN_HEARTBEAT,
            "must be at least 10 seconds",
        )
    })?;
    settings
        .warning_queue_size
        .filter(|size| *size == 0)
        .map_or(Ok(()), |_| {
            Err(Error::InvalidOption {
                option: "warning_queue_size",
                rule: "must be at least 1",
            })
        })
}

fn at_least(
    option: &'static str,
    value: Duration,
    minimum: Duration,
    rule: &'static str,
) -> Result<(), Error> {
    (value >= minimum)
        .then_some(())
        .ok_or(Error::InvalidOption { option, rule })
}

fn fits_in_seconds(option: &'static str, value: Duration) -> Result<(), Error> {
    (value.as_secs() <= MAX_SECONDS)
        .then_some(())
        .ok_or(Error::InvalidOption {
            option,
            rule: "is too large",
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_to_a_standard_unpartitioned_queue() {
        let options = QueueOptions::builder().build().unwrap();
        assert_eq!(options.policy(), QueuePolicy::Standard);
        assert!(!options.partition());
        assert_eq!(
            options.settings(),
            &QueueSettings::default()
        );
    }

    #[test]
    fn rejects_expiration_under_one_second() {
        let result = QueueOptions::builder()
            .expire_in(Duration::from_millis(500))
            .build();
        assert!(matches!(
            result,
            Err(Error::InvalidOption {
                option: "expire_in",
                ..
            })
        ));
    }

    #[test]
    fn rejects_heartbeat_under_ten_seconds() {
        let result = QueueOptions::builder()
            .heartbeat(Duration::from_secs(9))
            .build();
        assert!(matches!(
            result,
            Err(Error::InvalidOption {
                option: "heartbeat",
                ..
            })
        ));
    }

    #[test]
    fn rejects_zero_warning_queue_size() {
        let result = QueueOptions::builder().warning_queue_size(0).build();
        assert!(matches!(
            result,
            Err(Error::InvalidOption {
                option: "warning_queue_size",
                ..
            })
        ));
    }

    #[test]
    fn rejects_an_invalid_dead_letter_name() {
        let result = QueueOptions::builder().dead_letter("bad name").build();
        assert!(matches!(
            result,
            Err(Error::InvalidQueueName(_))
        ));
    }

    #[test]
    fn accepts_zero_delete_after_to_keep_jobs_forever() {
        assert!(
            QueueOptions::builder()
                .delete_after(Duration::ZERO)
                .build()
                .is_ok()
        );
    }

    #[test]
    fn update_without_changes_fails() {
        assert!(matches!(
            UpdateQueueOptions::builder().build(),
            Err(Error::InvalidOption {
                option: "update",
                ..
            })
        ));
    }

    #[test]
    fn update_can_clear_the_dead_letter() {
        let options = UpdateQueueOptions::builder()
            .clear_dead_letter()
            .build()
            .unwrap();
        assert_eq!(options.dead_letter(), Patch::Clear);
    }
}

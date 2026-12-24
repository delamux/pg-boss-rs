use std::time::Duration;

use serde_json::Value;

use super::{
    Backoff, JobGroup, JobId, Patch, QueueName, QueueSettings, StartAfter, queue_options::validate,
};
use crate::Error;

/// Which of the jobs sharing a singleton key an update targets.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum KeyMatch {
    /// The most recently created one.
    #[default]
    Newest,
    /// The first created one.
    Oldest,
    /// Every one.
    All,
}

/// The waiting jobs an update or upsert edits.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum JobTarget {
    /// The job with this id.
    Id(JobId),
    /// The jobs with this singleton key.
    Key(String, KeyMatch),
}

impl JobTarget {
    /// The newest job with this singleton key.
    pub fn key(key: impl Into<String>) -> Self {
        Self::Key(key.into(), KeyMatch::Newest)
    }

    pub(crate) fn by_key(&self) -> bool {
        matches!(self, JobTarget::Key(..))
    }

    pub(crate) fn singleton_key(&self) -> Option<&str> {
        match self {
            JobTarget::Id(_) => None,
            JobTarget::Key(key, _) => Some(key),
        }
    }
}

/// Changes to a waiting job. Fields left unset keep their value.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct JobUpdate {
    pub(crate) data: Option<Value>,
    pub(crate) priority: Option<i32>,
    pub(crate) start_after: Option<StartAfter>,
    pub(crate) settings: QueueSettings,
    pub(crate) dead_letter: Patch<QueueName>,
    pub(crate) heartbeat: Patch<Duration>,
    pub(crate) group: Patch<JobGroup>,
}

impl JobUpdate {
    /// Starts building an update.
    pub fn builder() -> JobUpdateBuilder {
        JobUpdateBuilder::default()
    }
}

/// Builder for [`JobUpdate`].
#[derive(Debug, Clone, Default)]
pub struct JobUpdateBuilder {
    update: JobUpdate,
    dead_letter: Patch<String>,
}

impl JobUpdateBuilder {
    /// Replaces the payload.
    pub fn data(mut self, data: Value) -> Self {
        self.update.data = Some(data);
        self
    }

    /// Changes the priority.
    pub fn priority(mut self, priority: i32) -> Self {
        self.update.priority = Some(priority);
        self
    }

    /// Changes when the job becomes available. Its retention window moves with it.
    pub fn start_after(mut self, start_after: StartAfter) -> Self {
        self.update.start_after = Some(start_after);
        self
    }

    /// Changes the retry limit.
    pub fn retry_limit(mut self, limit: u32) -> Self {
        self.update.settings.retry_limit = Some(limit);
        self
    }

    /// Changes the retry delay.
    pub fn retry_delay(mut self, delay: Duration) -> Self {
        self.update.settings.retry_delay = Some(delay);
        self
    }

    /// Changes the backoff.
    pub fn backoff(mut self, backoff: Backoff) -> Self {
        self.update.settings.backoff = Some(backoff);
        self
    }

    /// Changes how long a worker may hold the job.
    pub fn expire_in(mut self, duration: Duration) -> Self {
        self.update.settings.expire_in = Some(duration);
        self
    }

    /// Changes how long the job waits before it is deleted unstarted, counted from its start time.
    pub fn retention(mut self, duration: Duration) -> Self {
        self.update.settings.retention = Some(duration);
        self
    }

    /// Changes how long the job is kept once finished.
    pub fn delete_after(mut self, duration: Duration) -> Self {
        self.update.settings.delete_after = Some(duration);
        self
    }

    /// Changes the dead letter queue.
    pub fn dead_letter(mut self, queue: impl Into<String>) -> Self {
        self.dead_letter = Patch::Set(queue.into());
        self
    }

    /// Removes the dead letter queue.
    pub fn clear_dead_letter(mut self) -> Self {
        self.dead_letter = Patch::Clear;
        self
    }

    /// Changes the heartbeat interval.
    pub fn heartbeat(mut self, interval: Duration) -> Self {
        self.update.heartbeat = Patch::Set(interval);
        self
    }

    /// Turns heartbeats off.
    pub fn clear_heartbeat(mut self) -> Self {
        self.update.heartbeat = Patch::Clear;
        self
    }

    /// Changes the group.
    pub fn group(mut self, group: JobGroup) -> Self {
        self.update.group = Patch::Set(group);
        self
    }

    /// Takes the job out of its group.
    pub fn clear_group(mut self) -> Self {
        self.update.group = Patch::Clear;
        self
    }

    /// Validates the update.
    pub fn build(mut self) -> Result<JobUpdate, Error> {
        self.update.dead_letter = match self.dead_letter {
            Patch::Keep => Patch::Keep,
            Patch::Clear => Patch::Clear,
            Patch::Set(name) => Patch::Set(QueueName::try_from(name)?),
        };
        validate(&QueueSettings {
            heartbeat: match self.update.heartbeat {
                Patch::Set(interval) => Some(interval),
                Patch::Keep | Patch::Clear => None,
            },
            ..self.update.settings.clone()
        })?;
        Ok(self.update)
    }
}

/// What an upsert did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpsertResult {
    /// Ids of the jobs it edited or created.
    pub jobs: Vec<JobId>,
    /// How many existing jobs it edited.
    pub updated: usize,
    /// How many jobs it created.
    pub inserted: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reuses_the_queue_rules() {
        let result = JobUpdate::builder()
            .heartbeat(Duration::from_secs(1))
            .build();
        assert!(matches!(
            result,
            Err(Error::InvalidOption {
                option: "heartbeat",
                ..
            })
        ));
    }
}

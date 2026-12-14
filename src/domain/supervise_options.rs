use super::{QueueName, ReindexOptions};
use crate::Error;

/// What a supervision pass does about job indexes.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
enum ReindexChoice {
    /// The client's own reindex setting.
    #[default]
    Configured,
    /// Detect and warn about bloat, rebuild nothing.
    DetectOnly,
    /// Rebuild with these options.
    Rebuild(ReindexOptions),
}

/// Options of [`crate::PgBoss::supervise_with`]: which queue a pass covers, and how it treats job
/// indexes.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct SuperviseOptions {
    queue: Option<QueueName>,
    reindex: ReindexChoice,
}

impl SuperviseOptions {
    /// Starts building options.
    pub fn builder() -> SuperviseOptionsBuilder {
        SuperviseOptionsBuilder::default()
    }

    /// The queue the pass covers, every queue when `None`.
    pub(crate) fn queue(&self) -> Option<&QueueName> {
        self.queue.as_ref()
    }

    /// The reindex options the pass runs with, given the client's: `None` detects without
    /// rebuilding.
    pub(crate) fn reindex(&self, configured: Option<ReindexOptions>) -> Option<ReindexOptions> {
        match self.reindex {
            ReindexChoice::Configured => configured,
            ReindexChoice::DetectOnly => None,
            ReindexChoice::Rebuild(options) => Some(options),
        }
    }
}

/// Builds [`SuperviseOptions`].
#[derive(Debug, Default)]
pub struct SuperviseOptionsBuilder {
    queue: Option<String>,
    reindex: ReindexChoice,
}

impl SuperviseOptionsBuilder {
    /// Supervises only this queue.
    pub fn queue(mut self, name: impl Into<String>) -> Self {
        self.queue = Some(name.into());
        self
    }

    /// Rebuilds bloated job indexes with these options in this pass, whatever the client's
    /// setting. With `force`, every owned job index is rebuilt now.
    pub fn reindex(mut self, options: ReindexOptions) -> Self {
        self.reindex = ReindexChoice::Rebuild(options);
        self
    }

    /// Only detects and warns about bloated job indexes in this pass.
    pub fn no_reindex(mut self) -> Self {
        self.reindex = ReindexChoice::DetectOnly;
        self
    }

    /// Validates the options.
    pub fn build(self) -> Result<SuperviseOptions, Error> {
        Ok(SuperviseOptions {
            queue: self.queue.map(QueueName::try_from).transpose()?,
            reindex: self.reindex,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_cover_every_queue_with_the_configured_reindex() {
        let options = SuperviseOptions::default();
        let configured = Some(ReindexOptions::default());
        assert_eq!(options.queue(), None);
        assert_eq!(options.reindex(configured), configured);
        assert_eq!(options.reindex(None), None);
    }

    #[test]
    fn overrides_the_reindex_setting() {
        let forced = ReindexOptions::builder().force(true).build().unwrap();
        let rebuild = SuperviseOptions::builder().reindex(forced).build().unwrap();
        assert_eq!(rebuild.reindex(None), Some(forced));
        let detect = SuperviseOptions::builder().no_reindex().build().unwrap();
        assert_eq!(detect.reindex(Some(forced)), None);
    }

    #[test]
    fn validates_the_queue_name() {
        let options = SuperviseOptions::builder().queue("orders").build().unwrap();
        assert_eq!(
            options.queue().map(QueueName::as_str),
            Some("orders")
        );
        assert!(SuperviseOptions::builder().queue("").build().is_err());
    }
}

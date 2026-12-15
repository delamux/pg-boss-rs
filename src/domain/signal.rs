//! Cooperative cancellation for job handlers (upstream `job.signal`).

use std::sync::{Arc, OnceLock};

use super::engines::CancellationToken;

/// Why a job's signal was cancelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum CancelReason {
    /// The handler ran past the jobs' expiration; its jobs were failed.
    Timeout,
    /// The worker stopped and its grace period ran out; its jobs were failed.
    Shutdown,
    /// The heartbeat found the job no longer active under this worker's claim: it was retried,
    /// settled elsewhere, or settled by the handler itself.
    ClaimLost,
}

/// The cancellation signal a worker hands each job.
///
/// A handler doing long work should watch it, through [`JobSignal::cancelled`] or
/// [`JobSignal::is_cancelled`], and stop when it trips: the job's result can no longer land.
/// A job from [`crate::PgBoss::fetch`] gets a signal that never trips.
///
/// Signals take no part in comparing jobs: any two compare equal.
#[derive(Debug, Clone, Default)]
pub struct JobSignal {
    token: CancellationToken,
    own: Arc<OnceLock<CancelReason>>,
    batch: Arc<OnceLock<CancelReason>>,
}

impl JobSignal {
    /// Whether the signal has tripped.
    pub fn is_cancelled(&self) -> bool {
        self.token.is_cancelled()
    }

    /// Resolves once the signal trips.
    pub async fn cancelled(&self) {
        self.token.cancelled().await;
    }

    /// Why the signal tripped, once it has.
    pub fn reason(&self) -> Option<CancelReason> {
        self.own.get().or_else(|| self.batch.get()).copied()
    }

    /// A token that trips with the signal, for APIs built on `tokio_util`.
    #[deprecated(
        since = "0.2.0",
        note = "use `JobSignal::cancelled` or `JobSignal::is_cancelled`; the token ties callers to tokio-util"
    )]
    pub fn token(&self) -> CancellationToken {
        self.token.clone()
    }

    /// Trips this job's signal alone.
    pub(crate) fn cancel(&self, reason: CancelReason) {
        let _ = self.own.set(reason);
        self.token.cancel();
    }
}

impl PartialEq for JobSignal {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

/// The signal shared by a batch, which trips every job's signal at once.
#[derive(Debug, Default)]
pub(crate) struct BatchSignal {
    token: CancellationToken,
    reason: Arc<OnceLock<CancelReason>>,
}

impl BatchSignal {
    /// A signal for one job of the batch: it trips with the batch, or on its own.
    pub(crate) fn job(&self) -> JobSignal {
        JobSignal {
            token: self.token.child_token(),
            own: Arc::default(),
            batch: self.reason.clone(),
        }
    }

    /// Trips every job's signal.
    pub(crate) fn cancel(&self, reason: CancelReason) {
        let _ = self.reason.set(reason);
        self.token.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fresh_signal_never_trips() {
        let signal = JobSignal::default();
        assert!(!signal.is_cancelled());
        assert_eq!(signal.reason(), None);
    }

    #[test]
    fn the_batch_trips_every_job() {
        let batch = BatchSignal::default();
        let (first, second) = (batch.job(), batch.job());
        batch.cancel(CancelReason::Timeout);
        assert!(first.is_cancelled() && second.is_cancelled());
        assert_eq!(
            second.reason(),
            Some(CancelReason::Timeout)
        );
    }

    #[test]
    fn one_job_trips_alone() {
        let batch = BatchSignal::default();
        let (lost, kept) = (batch.job(), batch.job());
        lost.cancel(CancelReason::ClaimLost);
        assert!(lost.is_cancelled());
        assert!(!kept.is_cancelled());
        assert_eq!(
            lost.reason(),
            Some(CancelReason::ClaimLost)
        );
        batch.cancel(CancelReason::Shutdown);
        assert_eq!(
            lost.reason(),
            Some(CancelReason::ClaimLost)
        );
        assert_eq!(
            kept.reason(),
            Some(CancelReason::Shutdown)
        );
    }

    #[crate::domain::engines::test]
    async fn cancelled_resolves_when_tripped() {
        let batch = BatchSignal::default();
        let signal = batch.job();
        batch.cancel(CancelReason::Shutdown);
        signal.cancelled().await;
    }
}

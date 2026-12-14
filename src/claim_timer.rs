//! The timer of an interval pass that a claim decides (upstream `ClaimTimer`).
//!
//! Only one client in a deployment runs such a pass per interval: the one whose claim statement
//! stamps the row. The next attempt is measured from when that statement returned, not from when
//! the pass ended, so a slow pass does not push every later one back, and a refused client can
//! retry as soon as the winner's interval runs out. A pass that never reached its claim, say on a
//! connection error, is retried a full interval after it ended.

use std::{future::Future, time::Duration};

use tokio::{task::JoinHandle, time::Instant};

use crate::{Error, PgBoss};

/// When a pass's claim statement returned, and how long after that to claim again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Anchor {
    pub(crate) claimed_at: Instant,
    pub(crate) wait: Duration,
}

impl Anchor {
    /// The claim returned now; claim again after `wait`.
    pub(crate) fn now(wait: Duration) -> Self {
        Self {
            claimed_at: Instant::now(),
            wait,
        }
    }

    fn next_attempt(self) -> Instant {
        self.claimed_at + self.wait
    }
}

/// Runs `pass` after `first`, then whenever its anchor says, until the client stops. Failures are
/// reported on the event bus as `source`.
pub(crate) fn spawn<F, Fut>(
    boss: PgBoss,
    source: &'static str,
    interval: Duration,
    first: Duration,
    pass: F,
) -> JoinHandle<()>
where
    F: Fn(PgBoss) -> Fut + Send + 'static,
    Fut: Future<Output = Result<Option<Anchor>, Error>> + Send,
{
    let mut shutdown = boss.shutdown_signal();
    tokio::spawn(async move {
        let mut next = Instant::now() + first;
        while !*shutdown.borrow() {
            tokio::select! {
                () = tokio::time::sleep_until(next) => {}
                _ = shutdown.changed() => continue,
            }
            let anchor = pass(boss.clone())
                .await
                .inspect_err(|error| boss.event_bus().error(source, error))
                .ok()
                .flatten();
            next = anchor
                .map(Anchor::next_attempt)
                .unwrap_or_else(|| Instant::now() + interval);
        }
    })
}

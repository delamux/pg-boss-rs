//! The async runtime port: spawning tasks, timers, and the channels and locks the crate waits on.
//!
//! The rest of the crate reaches the runtime only through this module, the way it reaches the
//! database only through [`crate::db`]. The runtime itself lives in an adapter
//! (`crate::adapters::rt`, on tokio today); swapping it means writing another adapter with the
//! same items and pointing the alias in `src/adapters/mod.rs` at it.
//!
//! Two items are not the port's own. `select!` is the runtime's macro, re-exported: a macro has no
//! trait to stand behind. Pinning uses [`std::pin::pin!`], which needs no runtime at all.

pub(crate) use crate::adapters::rt::{
    Broadcast, CancellationToken, Instant, Mutex, MutexGuard, Notify, Subscription, Task,
    interval_at, oneshot, select, sleep, sleep_until, spawn, spawn_blocking, timeout, timeout_at,
    try_spawn, watch,
};
#[cfg(test)]
pub(crate) use crate::adapters::rt::{test, yield_now};

/// Sleeps for `duration` unless `stop` changes first. Returns whether the whole wait passed.
pub(crate) async fn nap(duration: std::time::Duration, stop: &mut watch::Receiver<bool>) -> bool {
    nap_until(Instant::now() + duration, stop).await
}

/// Sleeps until `deadline` unless `stop` changes first. Returns whether the deadline passed.
pub(crate) async fn nap_until(deadline: Instant, stop: &mut watch::Receiver<bool>) -> bool {
    select! {
        () = sleep_until(deadline) => true,
        _ = stop.changed() => false,
    }
}

/// A wait that ran out of time before its future resolved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Elapsed;

/// Why a [`Subscription`] returned no value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecvError {
    /// The subscriber fell behind and missed this many values.
    Lagged(u64),
    /// Every sender is gone.
    Closed,
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[crate::rt::test]
    async fn a_nap_runs_to_its_end_when_nothing_changes() {
        let (_sender, mut stop) = watch::channel(false);
        assert!(nap(Duration::from_millis(5), &mut stop).await);
    }

    #[crate::rt::test]
    async fn a_nap_ends_early_when_its_watch_changes() {
        let (sender, mut stop) = watch::channel(false);
        let napping = spawn(async move {
            nap_until(
                Instant::now() + Duration::from_secs(60),
                &mut stop,
            )
            .await
        });
        sender.send_replace(true);
        assert_eq!(napping.await.ok(), Some(false));
    }

    #[crate::rt::test]
    async fn a_task_yields_its_output() {
        assert_eq!(spawn(async { 7 }).await.ok(), Some(7));
    }

    #[crate::rt::test]
    async fn an_aborted_task_ends_with_an_error() {
        let task = spawn(std::future::pending::<()>());
        task.abort();
        assert!(task.await.is_err());
    }

    #[crate::rt::test]
    async fn a_timeout_elapses_on_the_runtime_clock() {
        let late = timeout(
            Duration::from_millis(20),
            std::future::pending::<()>(),
        )
        .await;
        assert_eq!(late, Err(Elapsed));
        let deadline = Instant::now() + Duration::from_secs(1);
        assert_eq!(
            timeout_at(deadline, async { 1 }).await,
            Ok(1)
        );
    }

    #[crate::rt::test]
    async fn a_subscriber_reports_what_it_missed() {
        let channel = Broadcast::new(1);
        let mut subscription = channel.subscribe();
        assert_eq!(subscription.try_recv(), Ok(None));
        channel.send(1);
        channel.send(2);
        assert_eq!(
            subscription.try_recv(),
            Err(RecvError::Lagged(1))
        );
        assert_eq!(subscription.recv().await, Ok(2));
        drop(channel);
        assert_eq!(
            subscription.recv().await,
            Err(RecvError::Closed)
        );
    }
}

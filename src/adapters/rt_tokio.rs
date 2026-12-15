//! The async runtime port on tokio (and tokio-util for the cancellation token).
//!
//! Tasks, timers and the synchronisation primitives the crate waits on. Where tokio's own type
//! already has the shape the port needs (an instant, a notifier, a lock, the watch and oneshot
//! channels), the port names it through an alias; where the crate wants its own shape (a task
//! whose error says nothing about tokio, a broadcast whose errors are the crate's), it wraps it.
//!
//! Every timer here runs on tokio's clock, so a test can still drive the client with
//! `tokio::time::pause` and `tokio::time::advance`.

use std::{
    fmt,
    future::{Future, IntoFuture},
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use tokio::sync::broadcast;

use crate::{
    EventStreamError,
    rt::{Elapsed, RecvError},
};

/// `select!` is tokio's: a macro has no trait to stand behind, and writing a second one would
/// copy tokio's fairness and cancellation rules for no gain. Callers name it as `rt::select!`, so
/// swapping runtimes means re-exporting another `select!` here (the `futures` crate has one with
/// the same shape).
pub(crate) use tokio::select;
/// Gives way to other tasks once.
#[cfg(test)]
pub(crate) use tokio::task::yield_now;
/// Async tests run on tokio's test runtime: `#[crate::rt::test]`.
#[cfg(test)]
pub(crate) use tokio::test;

/// A point on the runtime's clock, which a paused test clock moves.
pub(crate) type Instant = tokio::time::Instant;
/// A ticker that fires at a fixed period, catching up on ticks it missed.
pub(crate) type Interval = tokio::time::Interval;
/// Wakes tasks waiting on it.
pub(crate) type Notify = tokio::sync::Notify;
/// A lock held across awaits.
pub(crate) type Mutex<T> = tokio::sync::Mutex<T>;
/// The guard of a [`Mutex`].
pub(crate) type MutexGuard<'a, T> = tokio::sync::MutexGuard<'a, T>;
/// A cancellation flag that trips its child tokens with it.
///
/// Kept as tokio-util's type because the deprecated [`crate::JobSignal::token`] hands it out.
pub(crate) type CancellationToken = tokio_util::sync::CancellationToken;

/// A single value that many receivers watch for changes.
pub(crate) mod watch {
    pub(crate) use tokio::sync::watch::{Receiver, Sender, channel};
}

/// A channel for one value.
pub(crate) mod oneshot {
    pub(crate) use tokio::sync::oneshot::{Sender, channel};
}

/// A spawned task. Dropping it detaches the task; [`Task::abort`] ends it.
///
/// Awaiting it yields the task's output, or a [`TaskError`] when it panicked or was aborted.
#[derive(Debug)]
pub(crate) struct Task<T>(tokio::task::JoinHandle<T>);

impl<T> Task<T> {
    /// Ends the task at its next await.
    pub(crate) fn abort(&self) {
        self.0.abort();
    }

    /// Whether the task has ended.
    pub(crate) fn is_finished(&self) -> bool {
        self.0.is_finished()
    }
}

impl<T> Future for Task<T> {
    type Output = Result<T, TaskError>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(context).map_err(TaskError)
    }
}

/// Why a task gave no output: it panicked or was aborted.
#[derive(Debug)]
pub(crate) struct TaskError(tokio::task::JoinError);

impl fmt::Display for TaskError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl std::error::Error for TaskError {}

/// Runs `future` on the runtime, in the background.
#[track_caller]
pub(crate) fn spawn<F>(future: F) -> Task<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    Task(tokio::spawn(future))
}

/// Runs the blocking `work` on the runtime's pool of threads for blocking code, off the async
/// workers.
pub(crate) fn spawn_blocking<F, T>(work: F) -> Task<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    Task(tokio::task::spawn_blocking(work))
}

/// Like [`spawn`], but gives up and returns `None` when called outside the runtime, where
/// [`spawn`] would panic.
pub(crate) fn try_spawn<F>(future: F) -> Option<Task<F::Output>>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    tokio::runtime::Handle::try_current()
        .ok()
        .map(|runtime| Task(runtime.spawn(future)))
}

/// Resolves once `duration` has passed, counted from this call.
pub(crate) fn sleep(duration: Duration) -> impl Future<Output = ()> + Send + Sync + 'static {
    tokio::time::sleep(duration)
}

/// Resolves at `deadline`.
pub(crate) fn sleep_until(deadline: Instant) -> impl Future<Output = ()> + Send + Sync + 'static {
    tokio::time::sleep_until(deadline)
}

/// A ticker whose first tick is at `start`, then one every `period`.
pub(crate) fn interval_at(start: Instant, period: Duration) -> Interval {
    tokio::time::interval_at(start, period)
}

/// Runs `future` for at most `within`, counted from this call.
pub(crate) fn timeout<F: IntoFuture>(
    within: Duration,
    future: F,
) -> impl Future<Output = Result<F::Output, Elapsed>> {
    let timed = tokio::time::timeout(within, future);
    async move { timed.await.map_err(|_| Elapsed) }
}

/// Runs `future` until `deadline` at most.
pub(crate) fn timeout_at<F: IntoFuture>(
    deadline: Instant,
    future: F,
) -> impl Future<Output = Result<F::Output, Elapsed>> {
    let timed = tokio::time::timeout_at(deadline, future);
    async move { timed.await.map_err(|_| Elapsed) }
}

/// The sending side of a channel where every subscriber gets every value, keeping at most a
/// capacity of them per subscriber.
#[derive(Debug)]
pub(crate) struct Broadcast<T>(broadcast::Sender<T>);

impl<T: Clone> Broadcast<T> {
    /// A channel that buffers `capacity` values per subscriber.
    pub(crate) fn new(capacity: usize) -> Self {
        Self(broadcast::channel(capacity).0)
    }

    /// Sends `value` to the current subscribers; with none, it is dropped.
    pub(crate) fn send(&self, value: T) {
        drop(self.0.send(value));
    }

    /// A subscription that receives the values sent from now on.
    pub(crate) fn subscribe(&self) -> Subscription<T> {
        Subscription(self.0.subscribe())
    }
}

/// One subscriber of a [`Broadcast`].
#[derive(Debug)]
pub(crate) struct Subscription<T>(broadcast::Receiver<T>);

impl<T: Clone> Subscription<T> {
    /// Waits for the next value.
    pub(crate) async fn recv(&mut self) -> Result<T, RecvError> {
        self.0.recv().await.map_err(recv_error)
    }

    /// The next value if one is buffered, without waiting.
    pub(crate) fn try_recv(&mut self) -> Result<Option<T>, RecvError> {
        match self.0.try_recv() {
            Ok(value) => Ok(Some(value)),
            Err(broadcast::error::TryRecvError::Empty) => Ok(None),
            Err(broadcast::error::TryRecvError::Lagged(missed)) => Err(RecvError::Lagged(missed)),
            Err(broadcast::error::TryRecvError::Closed) => Err(RecvError::Closed),
        }
    }

    /// Another subscription that starts with the values sent from now on.
    pub(crate) fn resubscribe(&self) -> Self {
        Self(self.0.resubscribe())
    }
}

fn recv_error(error: broadcast::error::RecvError) -> RecvError {
    match error {
        broadcast::error::RecvError::Lagged(missed) => RecvError::Lagged(missed),
        broadcast::error::RecvError::Closed => RecvError::Closed,
    }
}

/// Part of the public API: [`EventStreamError`] converts from tokio's broadcast error. The impl
/// lives here, with the only code allowed to name tokio, and stays for compatibility.
impl From<broadcast::error::RecvError> for EventStreamError {
    fn from(error: broadcast::error::RecvError) -> Self {
        EventStreamError::from_recv(recv_error(error))
    }
}

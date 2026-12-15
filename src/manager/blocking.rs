//! CPU-bound handlers: synchronous handlers run on the blocking pool, so heavy jobs neither stall
//! the async workers nor the rest of the application.

use std::sync::Arc;

use serde_json::Value;

use crate::{
    Error, PgBoss,
    domain::{Job, WorkOptions, WorkerId},
    rt,
    work::worker::HandlerError,
};

impl PgBoss {
    /// Works the queue like [`PgBoss::work`] with a synchronous handler, run on the runtime's
    /// blocking pool: for CPU-bound jobs that would otherwise stall the async workers.
    ///
    /// A blocking handler cannot be interrupted. When a batch outlives its expiration the job
    /// fails as usual, but the handler runs on until it returns; check
    /// [`JobSignal::is_cancelled`](crate::JobSignal::is_cancelled) to stop early.
    pub async fn work_blocking<H>(
        &self,
        name: &str,
        options: WorkOptions,
        handler: H,
    ) -> Result<WorkerId, Error>
    where
        H: Fn(Vec<Job>) -> Result<Value, HandlerError> + Send + Sync + 'static,
    {
        let handler = Arc::new(handler);
        self.work(name, options, move |jobs| {
            run_blocking(handler.clone(), jobs)
        })
        .await
    }
}

/// Runs `handler` on the blocking pool; a panic becomes a handler error, as it does in a worker.
pub(crate) async fn run_blocking<H, I, R>(handler: Arc<H>, input: I) -> Result<R, HandlerError>
where
    H: Fn(I) -> Result<R, HandlerError> + Send + Sync + 'static,
    I: Send + 'static,
    R: Send + 'static,
{
    rt::spawn_blocking(move || handler(input))
        .await
        .unwrap_or_else(|error| Err(format!("handler panicked: {error}").into()))
}

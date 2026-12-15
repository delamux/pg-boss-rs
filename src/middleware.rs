//! Middleware around [`crate::PgBoss::work`] handlers: behaviour shared by every handler, such
//! as logging, metrics or idempotency checks, written once.
//!
//! ```no_run
//! use pg_boss::middleware::{Stack, Tracing, from_fn};
//! use pg_boss::{HandlerError, PgBoss, WorkOptions};
//! use serde_json::Value;
//!
//! # async fn run(boss: PgBoss) -> Result<(), pg_boss::Error> {
//! let handler = Stack::new()
//!     .layer(Tracing)
//!     .layer(from_fn(|jobs, next| async move {
//!         // runs before and after the handler
//!         next.run(jobs).await
//!     }))
//!     .handler(|_jobs| async { Ok::<Value, HandlerError>(Value::Null) });
//! boss.work("emails", WorkOptions::default(), handler).await?;
//! # Ok(())
//! # }
//! ```

use std::{future::Future, pin::Pin, sync::Arc, time::Instant};

use serde_json::Value;

use crate::{domain::Job, work::worker::HandlerError};

/// The future a handler or middleware returns for a batch.
pub type BatchFuture = Pin<Box<dyn Future<Output = Result<Value, HandlerError>> + Send>>;

type Handler = Arc<dyn Fn(Vec<Job>) -> BatchFuture + Send + Sync>;

/// A step around the handler. It gets the batch and the rest of the stack, and decides whether
/// and how to call it.
pub trait Middleware: Send + Sync + 'static {
    /// Handles a batch, usually by calling `next.run(jobs)` and acting on the result.
    fn call(&self, jobs: Vec<Job>, next: Next) -> BatchFuture;
}

/// The rest of the stack: the following middleware, and the handler last.
#[derive(Clone)]
pub struct Next {
    chain: Arc<Chain>,
    index: usize,
}

struct Chain {
    layers: Vec<Arc<dyn Middleware>>,
    handler: Handler,
}

impl Next {
    /// Runs the rest of the stack on `jobs`.
    pub fn run(self, jobs: Vec<Job>) -> BatchFuture {
        match self.chain.layers.get(self.index).cloned() {
            Some(layer) => {
                let next = Self {
                    chain: self.chain,
                    index: self.index + 1,
                };
                layer.call(jobs, next)
            }
            None => (self.chain.handler)(jobs),
        }
    }
}

/// Middleware in the order they wrap the handler: the first added runs first.
#[derive(Default, Clone)]
pub struct Stack {
    layers: Vec<Arc<dyn Middleware>>,
}

impl Stack {
    /// An empty stack.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a middleware inside the ones already added.
    pub fn layer(mut self, middleware: impl Middleware) -> Self {
        self.layers.push(Arc::new(middleware));
        self
    }

    /// Wraps `handler`, giving a handler for [`crate::PgBoss::work`].
    pub fn handler<H, Fut>(
        self,
        handler: H,
    ) -> impl Fn(Vec<Job>) -> BatchFuture + Send + Sync + 'static
    where
        H: Fn(Vec<Job>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, HandlerError>> + Send + 'static,
    {
        let chain = Arc::new(Chain {
            layers: self.layers,
            handler: Arc::new(move |jobs| Box::pin(handler(jobs))),
        });
        move |jobs| {
            Next {
                chain: chain.clone(),
                index: 0,
            }
            .run(jobs)
        }
    }
}

/// A middleware written as a closure.
pub struct FromFn<F>(F);

/// Makes a middleware of `f`, which gets the batch and the rest of the stack.
pub fn from_fn<F, Fut>(f: F) -> FromFn<F>
where
    F: Fn(Vec<Job>, Next) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Value, HandlerError>> + Send + 'static,
{
    FromFn(f)
}

impl<F, Fut> Middleware for FromFn<F>
where
    F: Fn(Vec<Job>, Next) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Value, HandlerError>> + Send + 'static,
{
    fn call(&self, jobs: Vec<Job>, next: Next) -> BatchFuture {
        Box::pin((self.0)(jobs, next))
    }
}

/// Logs each batch with `tracing`: its queue, size, duration and outcome.
#[derive(Debug, Clone, Copy, Default)]
pub struct Tracing;

impl Middleware for Tracing {
    fn call(&self, jobs: Vec<Job>, next: Next) -> BatchFuture {
        let queue = jobs
            .first()
            .map(|job| job.name().to_string())
            .unwrap_or_default();
        let size = jobs.len();
        Box::pin(async move {
            let started = Instant::now();
            let result = next.run(jobs).await;
            let elapsed_ms = started.elapsed().as_millis();
            match &result {
                Ok(_) => tracing::info!(%queue, size, elapsed_ms, "batch handled"),
                Err(error) => tracing::warn!(%queue, size, elapsed_ms, %error, "batch failed"),
            }
            result
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use serde_json::json;

    use super::*;

    fn record(log: &Arc<Mutex<Vec<&'static str>>>, name: &'static str) -> impl Middleware {
        let log = log.clone();
        from_fn(move |jobs, next: Next| {
            let log = log.clone();
            async move {
                log.lock().unwrap().push(name);
                let result = next.run(jobs).await;
                log.lock().unwrap().push(name);
                result
            }
        })
    }

    #[crate::rt::test]
    async fn runs_layers_in_order_around_the_handler() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let inner = log.clone();
        let handler = Stack::new()
            .layer(record(&log, "outer"))
            .layer(record(&log, "inner"))
            .handler(move |_| {
                let inner = inner.clone();
                async move {
                    inner.lock().unwrap().push("handler");
                    Ok(json!(1))
                }
            });
        assert_eq!(
            handler(Vec::new()).await.unwrap(),
            json!(1)
        );
        assert_eq!(
            *log.lock().unwrap(),
            vec!["outer", "inner", "handler", "inner", "outer"]
        );
    }

    #[crate::rt::test]
    async fn a_layer_can_short_circuit() {
        let handler = Stack::new()
            .layer(from_fn(|_, _| async {
                Err::<Value, HandlerError>("skipped".into())
            }))
            .handler(|_| async { panic!("the handler must not run") });
        assert_eq!(
            handler(Vec::new()).await.unwrap_err().to_string(),
            "skipped"
        );
    }
}

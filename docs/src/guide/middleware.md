# Middleware

Middleware wraps handlers with behaviour shared by all of them, such as logging, metrics,
idempotency checks or tenant context, written once.

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use pg_boss::middleware::{Stack, Tracing, from_fn};

let handler = Stack::new()
    .layer(Tracing)                              // logs queue, size, duration and outcome
    .layer(from_fn(|jobs, next| async move {
        let started = std::time::Instant::now();
        let result = next.run(jobs).await;       // the rest of the stack, then the handler
        metrics::histogram!("batch_seconds").record(started.elapsed().as_secs_f64());
        result
    }))
    .handler(|jobs| async move {
        // your handler
        Ok::<Value, HandlerError>(Value::Null)
    });

boss.work("emails", WorkOptions::default(), handler).await?;
# Ok(())
# }
```

Layers run in the order they are added. A layer may:

- call `next.run(jobs)` and inspect or change the result,
- change the batch before passing it on,
- return early without calling `next` (for example to skip jobs already processed).

For reusable middleware, implement the trait:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use pg_boss::middleware::{BatchFuture, Middleware, Next};

struct Idempotency { /* ... */ }

impl Middleware for Idempotency {
    fn call(&self, jobs: Vec<Job>, next: Next) -> BatchFuture {
        Box::pin(async move {
            // filter out jobs already seen, then:
            next.run(jobs).await
        })
    }
}
# Ok(())
# }
```

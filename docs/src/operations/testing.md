# Testing with spies and clocks

## Spies

With `enable_spies(true)`, the client records what happens to each job of a queue, so tests can
wait for an outcome instead of sleeping:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
# let url = "postgres://localhost/app";
use pg_boss::SpyState;

let boss = PgBoss::builder().connection_string(url).enable_spies(true).build()?;
boss.start().await?;
let spy = boss.spy("emails")?;

let id = boss.send("emails", json!({ "to": "ana" })).await?.unwrap();
let job = spy.wait_for_job_with_id(id, SpyState::Completed).await;

// or by payload, for jobs a worker or schedule created
let job = spy.wait_for_job(|data| data["to"] == "ana", SpyState::Failed).await;
# Ok(())
# }
```

States: `Created`, `Active`, `Completed`, `Failed`. `spy.clear()` and `boss.clear_spies()` reset
them.

## Drain

`drain()` waits until the workers find nothing left: send, drain, assert. `drain_with(DrainOptions::queue("q")?.timeout(..))` waits for one queue, up to a time limit.

## Clock

The client reads the time through a `Clock` (`SystemClock` by default) for the clock-skew check,
`preview_schedule`'s default start and schedule validation. Inject your own:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
# let url = "postgres://localhost/app";
# let at = Timestamp::now();
use std::sync::Arc;
use pg_boss::{Clock, Timestamp};

#[derive(Debug)]
struct Fixed(Timestamp);
impl Clock for Fixed {
    fn now(&self) -> Timestamp { self.0 }
}

let boss = PgBoss::builder().connection_string(url).clock(Arc::new(Fixed(at))).build()?;
# Ok(())
# }
```

Job times themselves come from the database (`job_now()`), so the database stays the single
source of truth across clients.

## Isolation

Give each test its own schema (`.schema("test_emails")`) so tests can run in parallel against
one database.

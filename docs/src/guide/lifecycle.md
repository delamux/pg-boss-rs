# Start, stop and drain

## Start

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
boss.start().await?;   // returns the schema version
# Ok(())
# }
```

`start` checks the schema, installs or migrates it (unless `migrate(false)`), and spawns the
background tasks. If the database holds a newer schema than this crate knows, a `schema_newer`
warning is emitted.

To survive a database that is still booting:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use std::num::NonZeroU32;
use pg_boss::StartOptions;

boss.start_with(StartOptions::default().attempts(NonZeroU32::new(5).unwrap())).await?;
# Ok(())
# }
```

Failed attempts are retried after 1, 2, 4… seconds (at most 30), with a `start_retry` warning.
Configuration errors are not retried. `start` and `stop` are serialized, and a `stop` cancels a
`start` that is waiting to retry.

## Stop

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use pg_boss::StopOptions;

boss.stop().await?; // graceful, 30 s grace

boss.stop_with(StopOptions::default()
    .timeout(Duration::from_secs(20))  // grace period for running handlers
    .close(true))                      // close the pool afterwards
    .await?;
# Ok(())
# }
```

A graceful stop stops fetching, lets running handlers finish within the grace period, then trips
the [signals](cancellation.md) of jobs still running with `Shutdown` and fails them so they are
retried. `graceful(false)` skips the wait. Stopping a stopped client does nothing.

Wire it to your process signals:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# const GRACE: Duration = Duration::from_secs(30);
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
tokio::signal::ctrl_c().await?;
boss.stop_with(StopOptions::default().timeout(GRACE)).await?;
# Ok(())
# }
```

## Drain

`drain` waits until this client's workers find nothing more to fetch, which is handy in tests,
scripts and batch jobs:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
let result = boss.drain_with(DrainOptions::queue("emails")?.timeout(Duration::from_secs(30))).await?;
// or every queue: boss.drain()
# Ok(())
# }
```

It releases flow jobs as their dependencies finish and counts what was settled.

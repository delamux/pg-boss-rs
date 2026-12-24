# Start, stop and drain

## Start

```rust
boss.start().await?;   // returns the schema version
```

`start` checks the schema, installs or migrates it (unless `migrate(false)`), and spawns the
background tasks. If the database holds a newer schema than this crate knows, a `schema_newer`
warning is emitted.

To survive a database that is still booting:

```rust
use std::num::NonZeroU32;
use pg_boss::StartOptions;

boss.start_with(StartOptions::default().attempts(NonZeroU32::new(5).unwrap())).await?;
```

Failed attempts are retried after 1, 2, 4… seconds (at most 30), with a `start_retry` warning.
Configuration errors are not retried. `start` and `stop` are serialized, and a `stop` cancels a
`start` that is waiting to retry.

## Stop

```rust
use pg_boss::StopOptions;

boss.stop().await?; // graceful, 30 s grace

boss.stop_with(StopOptions::default()
    .timeout(Duration::from_secs(20))  // grace period for running handlers
    .close(true))                      // close the pool afterwards
    .await?;
```

A graceful stop stops fetching, lets running handlers finish within the grace period, then trips
the [signals](cancellation.md) of jobs still running with `Shutdown` and fails them so they are
retried. `graceful(false)` skips the wait. Stopping a stopped client does nothing.

Wire it to your process signals:

```rust
tokio::signal::ctrl_c().await?;
boss.stop_with(StopOptions::default().timeout(GRACE)).await?;
```

## Drain

`drain` waits until this client's workers find nothing more to fetch, which is handy in tests,
scripts and batch jobs:

```rust
let result = boss.drain_with(DrainOptions::queue("emails")?.timeout(Duration::from_secs(30))).await?;
// or every queue: boss.drain()
```

It releases flow jobs as their dependencies finish and counts what was settled.

# The client

`PgBoss` is the entry point. It is cheap to clone (an `Arc` inside): clone it into handlers,
HTTP routes and tasks.

```rust
let boss = PgBoss::builder()
    .connection_string("postgres://user:pass@host/db")
    .schema("pgboss")          // the default
    .max_connections(10)       // pool size, when the client opens the pool
    .application_name("billing")
    .build()?;
boss.start().await?;
```

## Bringing your own pool

Share your application's sqlx pool instead of opening another:

```rust
let pool = sqlx::PgPool::connect(&url).await?;
let boss = PgBoss::builder().pool(pool.clone()).build()?;
```

## Choosing what this process runs

A web server that only sends jobs does not need the background tasks:

```rust
let sender = PgBoss::builder()
    .pool(pool)
    .supervise(false)   // no maintenance
    .schedule(false)    // no cron
    .build()?;
```

Every builder option is listed in the [Configuration reference](../operations/configuration.md).

## Accessors

| Method | Returns |
|---|---|
| `schema()` | The schema name. |
| `pool()` | The underlying `PgPool`, for your own queries. |
| `events()` | An `EventStream` of [events](../operations/observability.md). |
| `get_wip_data()` | What each worker loop is doing. |
| `is_installed()`, `schema_version()` | Whether the schema exists, and its version. |
| `is_maintaining()`, `is_timekeeping()`, `is_resolving_flow()`, `is_bam_working()`, `is_checking_skew()` | Whether a background pass is running right now. |

## Ids, times and payloads

The API speaks its own value types, so no third-party date or id type leaks into your code:

| Type | What it is |
|---|---|
| `JobId`, `WorkerId`, `InstanceId`, `WarningId`, `BamId` | Ids, one type per kind. Each wraps a UUID (`as_uuid()`, `From<Uuid>`), prints and parses the hyphenated form and serializes as a string. |
| `Timestamp` | A UTC instant with microsecond precision. `now()`, `from_unix_millis()`, `checked_add(Duration)`, `duration_since()`; it reads and writes RFC 3339 (`FromStr`, `Display`, serde). |
| `TimeZone` | A validated IANA zone such as `Europe/Madrid`; `"Mars/Olympus".parse::<TimeZone>()` is an error. |
| `Payload` | An alias of `serde_json::Value`: JSON is what pg-boss stores. |

```rust
use std::time::Duration;
use pg_boss::{JobId, Timestamp};

let id: JobId = "a1b2c3d4-0000-4000-8000-000000000001".parse()?;
let soon = Timestamp::now().saturating_add(Duration::from_secs(30));
println!("{id} runs after {soon}"); // ... runs after 2026-12-14T09:00:30.123456Z
```

With the `chrono` feature, `Timestamp` converts to `chrono::DateTime<Utc>` with `From` and back
with `TryFrom`.

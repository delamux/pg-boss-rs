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
| `events()` | A broadcast receiver of [events](../operations/observability.md). |
| `get_wip_data()` | What each worker loop is doing. |
| `is_installed()`, `schema_version()` | Whether the schema exists, and its version. |
| `is_maintaining()`, `is_timekeeping()`, `is_resolving_flow()`, `is_bam_working()`, `is_checking_skew()` | Whether a background pass is running right now. |

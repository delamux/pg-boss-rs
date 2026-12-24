# Configuration reference

All options are set on `PgBoss::builder()`. Intervals take a `std::time::Duration`.

## Connection

| Option | Default | Meaning |
|---|---|---|
| `connection_string(url)` | — | Opens a pool on this URL. |
| `pool(PgPool)` | — | Uses your pool instead. |
| `max_connections(n)` | sqlx default | Size of the pool the client opens. |
| `application_name(name)` | `pgboss` | Shown in `pg_stat_activity`. |
| `schema(name)` | `pgboss` | Lower-case identifier, at most 50 bytes. |
| `create_schema(bool)` | true | Create the schema when missing. |
| `migrate(bool)` | true | Migrate on `start`. |
| `allow_schema_case_variant(bool)` | false | Accept a schema name differing only in case. |

## Background tasks

| Option | Default | Meaning |
|---|---|---|
| `supervise(bool)` | true | Run maintenance. |
| `supervise_interval` | 60 s | Maintenance pass interval (1 s – 24 h). |
| `maintenance_interval` | | Expiration and deletion pass interval. |
| `monitor_interval` | | Queue counting interval. |
| `queue_cache_interval` | | How often the queue cache refreshes. |
| `schedule(bool)` | true | Run the scheduler. |
| `cron_interval` | | Cron claim interval (at most 45 s). |
| `flow_interval` | | Flow resolver interval. |
| `bam(bool)`, `bam_interval` | true, ≥ 10 s | Deferred index builds. |
| `listen_notify(bool)` | true | LISTEN connection that wakes workers. |
| `notify_heartbeat_interval` | 10 s | How often the LISTEN connection is checked (≥ 100 ms). |
| `notify_heartbeat_timeout` | 5 s | How long a check may take (≥ 100 ms). |
| `clock_monitor_interval` | | Clock-skew check interval (1 – 600 s). |
| `register_instance(bool)`, `instance_heartbeat`, `instance_name` | | [Instance registry](maintenance.md#instance-registry). |

## Warnings and history

| Option | Default | Meaning |
|---|---|---|
| `persist_warnings(bool)` | | Store warnings in the `warning` table. |
| `warning_retention` | 365 days | How long to keep them, in whole days (≤ 365). |
| `persist_queue_stats(bool)` | | Store queue counts in `queue_stats`. |
| `queue_stat_retention` | 7 days | How long to keep them, in whole days (≤ 365). |
| `warning_queue_size` | 10 000 | Default backlog threshold for `queue_backlog`. |
| `warning_slow_query` | | Threshold for `slow_query`. |
| `monitor_vacuum(bool)` | | Vacuum health warnings. |

## Other

| Option | Meaning |
|---|---|
| `enable_spies(bool)` | [Spies](testing.md) for tests. |
| `clock(Arc<dyn Clock>)` | [Injected clock](testing.md#clock). |
| `opentelemetry(TelemetryOptions)` | [Tracing and metrics](observability.md), feature `opentelemetry`. |

Defaults left blank follow pg-boss 12.42; see the API documentation (`cargo doc --open`) for each
method's exact value and range.

## Job defaults

| Setting | Default |
|---|---|
| `retry_limit` | 2 |
| `retry_delay` | 0 |
| `expire_in` | 15 minutes |
| `retention` | 14 days |
| `delete_after` | 7 days |
| `polling_interval` | 2 s (≥ 500 ms) |
| `notify_polling_interval` | 30 s |
| `StopOptions::timeout` | 30 s (≥ 1 s) |

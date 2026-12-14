//! Keeps this client's row in the instance table: registered at start, refreshed on its own
//! heartbeat whether or not the client supervises, and marked stopped by a graceful stop.

use std::sync::{Mutex, OnceLock};

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::Row;
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::{
    Error, PgBoss,
    client::every_until_shutdown,
    db::safe,
    domain::{Instance, InstancesQuery},
    plans::instances as plan,
};

/// What the runtime column records for this port.
const RUNTIME: &str = "rust";
/// Recorded instead of connection details: which driver the pool comes from.
const ADAPTER: &str = "sqlx";
/// Host name when the system does not report one.
const UNKNOWN_HOST: &str = "localhost";
/// Column the registration returns.
const STARTED_ON: &str = "started_on";
/// Files and variables the host name is read from, first found wins.
const HOSTNAME_FILES: [&str; 2] = ["/proc/sys/kernel/hostname", "/etc/hostname"];
const HOSTNAME_VARIABLES: [&str; 2] = ["HOSTNAME", "COMPUTERNAME"];

/// When the first client of this process registered: the start of the process as far as the
/// instance table can tell, so rows with this pid from before it are earlier processes.
static PROCESS_START: OnceLock<DateTime<Utc>> = OnceLock::new();

/// This client's identity in the instance table.
#[derive(Debug)]
pub(crate) struct Registration {
    pub(crate) id: Uuid,
    name: Option<String>,
    started_on: Mutex<Option<DateTime<Utc>>>,
}

impl Registration {
    pub(crate) fn new(name: Option<String>) -> Self {
        Self {
            id: Uuid::new_v4(),
            name,
            started_on: Mutex::new(None),
        }
    }

    fn started_on(&self) -> Option<DateTime<Utc>> {
        self.started_on.lock().ok().and_then(|started| *started)
    }

    fn set_started_on(&self, value: Option<DateTime<Utc>>) {
        if let Ok(mut started) = self.started_on.lock() {
            *started = value;
        }
    }
}

/// Registers this client. A failure is logged; the next heartbeat registers again.
pub(crate) async fn register(boss: &PgBoss) {
    if let Err(error) = try_register(boss).await {
        boss.event_bus().error("registrar", &error);
    }
}

/// Beats every instance heartbeat interval until the client stops.
pub(crate) fn spawn(boss: PgBoss) -> JoinHandle<()> {
    let every = boss.settings().instance_heartbeat;
    every_until_shutdown(boss, every, |boss| async move {
        if let Err(error) = beat(&boss).await {
            boss.event_bus().error("registrar", &error);
        }
    })
}

/// Marks this client stopped. Best effort: a row left behind goes quiet like a crashed one.
pub(crate) async fn stop(boss: &PgBoss) {
    let marked = sqlx::query(safe(plan::stop_instance(boss.schema())))
        .bind(boss.registration().id)
        .execute(boss.pool())
        .await;
    if let Err(error) = marked {
        tracing::debug!(%error, "marking this instance stopped failed");
    }
    boss.registration().set_started_on(None);
}

async fn try_register(boss: &PgBoss) -> Result<(), Error> {
    let schema = boss.schema();
    let registration = boss.registration();
    let started_on: DateTime<Utc> = bind_columns(
        sqlx::query(safe(plan::register_instance(schema))),
        boss,
    )
    .fetch_one(boss.pool())
    .await?
    .try_get(STARTED_ON)?;
    registration.set_started_on(Some(started_on));

    let process_start = *PROCESS_START.get_or_init(Utc::now);
    sqlx::query(safe(plan::count_crash_restarts(schema)))
        .bind(registration.id)
        .bind(registration.name.as_deref())
        .bind(hostname())
        .bind(pid())
        .bind(process_start)
        .execute(boss.pool())
        .await?;
    sqlx::query(safe(plan::prune_instance_lives(schema)))
        .bind(registration.id)
        .bind(registration.name.as_deref())
        .bind(hostname())
        .execute(boss.pool())
        .await?;
    Ok(())
}

async fn beat(boss: &PgBoss) -> Result<(), Error> {
    match boss.registration().started_on() {
        None => try_register(boss).await,
        Some(started_on) => bind_columns(
            sqlx::query(safe(plan::heartbeat_instance(
                boss.schema(),
            ))),
            boss,
        )
        .bind(started_on)
        .execute(boss.pool())
        .await
        .map(drop)
        .map_err(Error::from),
    }
}

type InstanceQuery<'q> = sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>;

/// Binds `$1`..`$19`, the instance's columns, in the order of the plans.
fn bind_columns<'q>(query: InstanceQuery<'q>, boss: &PgBoss) -> InstanceQuery<'q> {
    let settings = boss.settings();
    let pool = boss.pool();
    let registration = boss.registration();
    query
        .bind(registration.id)
        .bind(registration.name.clone())
        .bind(hostname())
        .bind(pid())
        .bind(env!("CARGO_PKG_VERSION"))
        .bind(RUNTIME)
        .bind(seconds(settings.instance_heartbeat))
        .bind(settings.supervise)
        .bind(settings.schedule)
        .bind(settings.migrate)
        .bind(settings.persist_queue_stats)
        .bind(settings.persist_warnings)
        .bind(i32::try_from(pool.options().get_max_connections()).ok())
        .bind(i32::try_from(pool.size()).ok())
        .bind(i32::try_from(pool.num_idle()).ok())
        .bind(None::<i32>)
        .bind(workers(boss).to_string())
        .bind(None::<String>)
        .bind(recorded_config(boss).to_string())
}

/// One entry per `work` call.
fn workers(boss: &PgBoss) -> Value {
    boss.worker_summaries()
        .into_iter()
        .map(|(id, queue)| json!({"id": id, "queue": queue.as_str()}))
        .collect()
}

/// The options this client runs with, named as pg-boss names them, never connection details.
fn recorded_config(boss: &PgBoss) -> Value {
    let settings = boss.settings();
    json!({
        "adapter": ADAPTER,
        "useListenNotify": settings.listen,
        "instanceHeartbeatSeconds": seconds(settings.instance_heartbeat),
        "supervise": settings.supervise,
        "schedule": settings.schedule,
        "migrate": settings.migrate,
        "superviseIntervalSeconds": seconds(settings.supervise_interval),
        "maintenanceIntervalSeconds": seconds(settings.maintenance_interval),
        "monitorIntervalSeconds": seconds(settings.monitor_interval),
        "queueCacheIntervalSeconds": seconds(settings.queue_cache_interval),
        "flowIntervalSeconds": seconds(settings.flow_interval),
        "cronWorkerIntervalSeconds": seconds(settings.cron_interval),
        "persistWarnings": settings.persist_warnings,
        "warningRetentionDays": settings.warning_retention_days,
        "persistQueueStats": settings.persist_queue_stats,
        "queueStatRetentionDays": settings.queue_stat_retention_days,
        "warningQueueSize": settings.warning_queue_size,
    })
}

fn seconds(duration: std::time::Duration) -> i32 {
    i32::try_from(duration.as_secs()).unwrap_or(i32::MAX)
}

fn pid() -> i32 {
    i32::try_from(std::process::id()).unwrap_or(i32::MAX)
}

fn hostname() -> String {
    let from_file = HOSTNAME_FILES
        .iter()
        .filter_map(|path| std::fs::read_to_string(path).ok())
        .map(|text| text.trim().to_string())
        .find(|name| !name.is_empty());
    from_file
        .or_else(|| {
            HOSTNAME_VARIABLES
                .iter()
                .filter_map(|variable| std::env::var(variable).ok())
                .find(|name| !name.is_empty())
        })
        .unwrap_or_else(|| UNKNOWN_HOST.to_string())
}

#[derive(sqlx::FromRow)]
struct InstanceRow {
    id: Uuid,
    name: Option<String>,
    host: String,
    pid: i32,
    version: String,
    node_version: String,
    application_name: Option<String>,
    heartbeat_seconds: i32,
    supervise: bool,
    schedule: bool,
    migrate: bool,
    persist_queue_stats: bool,
    persist_warnings: bool,
    pool_max: Option<i32>,
    pool_total: Option<i32>,
    pool_idle: Option<i32>,
    pool_waiting: Option<i32>,
    workers: Value,
    metrics: Option<Value>,
    config: Value,
    crash_restarts: i32,
    crash_restarts_since: Option<DateTime<Utc>>,
    started_on: DateTime<Utc>,
    heartbeat_on: DateTime<Utc>,
    stopped_on: Option<DateTime<Utc>>,
    live: bool,
}

impl From<InstanceRow> for Instance {
    fn from(row: InstanceRow) -> Self {
        Instance {
            id: row.id,
            name: row.name,
            host: row.host,
            pid: row.pid,
            version: row.version,
            runtime_version: row.node_version,
            application_name: row.application_name,
            heartbeat_seconds: row.heartbeat_seconds,
            supervise: row.supervise,
            schedule: row.schedule,
            migrate: row.migrate,
            persist_queue_stats: row.persist_queue_stats,
            persist_warnings: row.persist_warnings,
            pool_max: row.pool_max,
            pool_total: row.pool_total,
            pool_idle: row.pool_idle,
            pool_waiting: row.pool_waiting,
            workers: row.workers,
            metrics: row.metrics,
            config: row.config,
            crash_restarts: row.crash_restarts,
            crash_restarts_since: row.crash_restarts_since,
            started_on: row.started_on,
            heartbeat_on: row.heartbeat_on,
            stopped_on: row.stopped_on,
            live: row.live,
        }
    }
}

impl PgBoss {
    /// The pg-boss clients registered on this database, by start then id, with whether each is
    /// still live.
    pub async fn get_instances(&self, query: InstancesQuery) -> Result<Vec<Instance>, Error> {
        let rows: Vec<InstanceRow> = sqlx::query_as(safe(plan::get_instances(self.schema())))
            .bind(query.after)
            .bind(i64::from(query.limit))
            .fetch_all(self.pool())
            .await?;
        if let (Some(after), true) = (query.after, rows.is_empty()) {
            let exists: bool = sqlx::query_scalar(safe(plan::instance_exists(
                self.schema(),
            )))
            .bind(after)
            .fetch_one(self.pool())
            .await?;
            if !exists {
                return Err(Error::InvalidOption {
                    option: "after",
                    rule: "must name an instance that still exists",
                });
            }
        }
        Ok(rows.into_iter().map(Instance::from).collect())
    }

    /// The id this client registers under in the instance table.
    pub fn instance_id(&self) -> Uuid {
        self.registration().id
    }
}

/// Deletes long-quiet rows and bounds the dead ones. Best effort: a role without rights on the
/// instance table must not stop supervision.
pub(crate) async fn maintain(boss: &PgBoss) {
    for sql in [
        plan::delete_old_instances(boss.schema()),
        plan::trim_dead_instances(boss.schema()),
    ] {
        if let Err(error) = sqlx::query(safe(sql)).execute(boss.pool()).await {
            boss.event_bus().error("registrar", &error);
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_some_host_name() {
        assert!(!hostname().is_empty());
    }
}

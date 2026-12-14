//! Keeps this client's row in the instance table: registered at start, refreshed on its own
//! heartbeat whether or not the client supervises, and marked stopped by a graceful stop.

use std::sync::{Mutex, OnceLock};

use serde_json::{Value, json};
use tokio::task::JoinHandle;

use crate::{
    Error, PgBoss, WorkOptions,
    adapters::sql,
    client::every_until_shutdown,
    db::{Db, RowReader, Statement, from_row},
    domain::{GroupConcurrency, Instance, InstancesQuery, QueueName},
    domain::{InstanceId, Timestamp, WorkerId},
    events::WipData,
    host_metrics::Sampler,
    plans::instances as plan,
};

/// What the runtime column records for this port.
const RUNTIME: &str = "rust";
/// Host name when the system does not report one.
const UNKNOWN_HOST: &str = "localhost";
/// Column the registration returns.
const STARTED_ON: &str = "started_on";
/// Column the crash recount time comes back in.
const RECOUNT_AT: &str = "recount_at";
/// The soonest a crash recount runs.
const RECOUNT_MIN_DELAY: std::time::Duration = std::time::Duration::from_secs(1);
/// Files and variables the host name is read from, first found wins.
const HOSTNAME_FILES: [&str; 2] = ["/proc/sys/kernel/hostname", "/etc/hostname"];
const HOSTNAME_VARIABLES: [&str; 2] = ["HOSTNAME", "COMPUTERNAME"];

/// When the first client of this process registered: the start of the process as far as the
/// instance table can tell, so rows with this pid from before it are earlier processes.
static PROCESS_START: OnceLock<Timestamp> = OnceLock::new();

/// This client's identity in the instance table.
#[derive(Debug)]
pub(crate) struct Registration {
    pub(crate) id: InstanceId,
    name: Option<String>,
    started_on: Mutex<Option<Timestamp>>,
    sampler: Sampler,
    /// The `start` attempt this registration comes from, counted from 1.
    start_attempt: std::sync::atomic::AtomicU32,
}

impl Registration {
    pub(crate) fn new(name: Option<String>) -> Self {
        Self {
            id: InstanceId::random(),
            name,
            started_on: Mutex::new(None),
            sampler: Sampler::default(),
            start_attempt: std::sync::atomic::AtomicU32::new(1),
        }
    }

    /// Records which `start` attempt registers this client.
    pub(crate) fn set_start_attempt(&self, attempt: u32) {
        self.start_attempt.store(
            attempt,
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    /// The attempt worth recording: only one past the first.
    fn retried_start(&self) -> Option<u32> {
        Some(
            self.start_attempt
                .load(std::sync::atomic::Ordering::Relaxed),
        )
        .filter(|attempt| *attempt > 1)
    }

    fn started_on(&self) -> Option<Timestamp> {
        self.started_on.lock().ok().and_then(|started| *started)
    }

    fn set_started_on(&self, value: Option<Timestamp>) {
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
    let marked = Statement::new(plan::stop_instance(boss.schema()))
        .bind(boss.registration().id)
        .execute(&mut boss.pool())
        .await;
    if let Err(error) = marked {
        tracing::debug!(%error, "marking this instance stopped failed");
    }
    boss.registration().set_started_on(None);
}

async fn try_register(boss: &PgBoss) -> Result<(), Error> {
    let schema = boss.schema();
    let registration = boss.registration();
    let started_on: Timestamp = boss
        .pool()
        .fetch_row(bind_columns(
            Statement::new(plan::register_instance(schema)),
            boss,
        ))
        .await?
        .get(STARTED_ON)?;
    registration.set_started_on(Some(started_on));

    if let Some(at) = count_crash_restarts(boss).await? {
        recount_crash_restarts(boss.clone(), at);
    }
    Statement::new(plan::prune_instance_lives(schema))
        .bind(registration.id)
        .bind(registration.name.as_deref())
        .bind(hostname())
        .execute(&mut boss.pool())
        .await?;
    Ok(())
}

/// Binds `$1`..`$5` of the crash count: this instance's id, name, host, pid and process start.
fn bind_crash_slot(statement: Statement, boss: &PgBoss) -> Statement {
    let registration = boss.registration();
    statement
        .bind(registration.id)
        .bind(registration.name.clone())
        .bind(hostname())
        .bind(pid())
        .bind(*PROCESS_START.get_or_init(Timestamp::now))
}

/// Counts this instance's crash restarts. Returns when to count again: when a row of the streak
/// that still reads live, without having beaten since this instance started, would go quiet.
async fn count_crash_restarts(boss: &PgBoss) -> Result<Option<Timestamp>, Error> {
    let schema = boss.schema();
    bind_crash_slot(
        Statement::new(plan::count_crash_restarts(schema)),
        boss,
    )
    .execute(&mut boss.pool())
    .await?;
    let recount_at: Option<Timestamp> = boss
        .pool()
        .fetch_row(bind_crash_slot(
            Statement::new(plan::crash_recount_at(schema)),
            boss,
        ))
        .await?
        .get(RECOUNT_AT)?;
    Ok(recount_at)
}

/// Counts again a second after `at`, and again after that while rows are still to go quiet, until
/// the client stops.
fn recount_crash_restarts(boss: PgBoss, at: Timestamp) {
    let mut shutdown = boss.shutdown_signal();
    tokio::spawn(async move {
        let mut next = Some(at);
        while let Some(at) = next {
            let wait = recount_delay(at, Timestamp::now());
            tokio::select! {
                () = tokio::time::sleep(wait) => {}
                _ = shutdown.changed() => return,
            }
            if *shutdown.borrow() {
                return;
            }
            next = count_crash_restarts(&boss).await.unwrap_or_else(|error| {
                boss.event_bus().error("registrar", &error);
                None
            });
        }
    });
}

/// A second past `at`, and never sooner than a second from now.
fn recount_delay(at: Timestamp, now: Timestamp) -> std::time::Duration {
    at.saturating_add(std::time::Duration::from_secs(1))
        .duration_since(now)
        .unwrap_or_default()
        .max(RECOUNT_MIN_DELAY)
}

async fn beat(boss: &PgBoss) -> Result<(), Error> {
    match boss.registration().started_on() {
        None => try_register(boss).await,
        Some(started_on) => bind_columns(
            Statement::new(plan::heartbeat_instance(boss.schema())),
            boss,
        )
        .bind(started_on)
        .execute(&mut boss.pool())
        .await
        .map(drop),
    }
}

/// Binds `$1`..`$19`, the instance's columns, in the order of the plans.
fn bind_columns(statement: Statement, boss: &PgBoss) -> Statement {
    let settings = boss.settings();
    let pool = sql::pool_stats(boss.pool());
    let registration = boss.registration();
    statement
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
        .bind(i32::try_from(pool.max).ok())
        .bind(i32::try_from(pool.size).ok())
        .bind(i32::try_from(pool.idle).ok())
        .bind(None::<i32>)
        .bind(workers(boss).to_string())
        .bind(registration.sampler.check().to_string())
        .bind(recorded_config(boss).to_string())
}

/// One entry per `work` call.
fn workers(boss: &PgBoss) -> Value {
    fold_workers(
        &boss.worker_summaries(),
        &boss.get_wip_data(),
    )
}

/// One entry per `work` call, folding its loops: how many there are, the jobs they hold, and
/// their latest fetch, settled batch and failure.
fn fold_workers(works: &[(WorkerId, QueueName, WorkOptions)], loops: &[WipData]) -> Value {
    works
        .iter()
        .map(|(id, queue, options)| {
            let own: Vec<&WipData> = loops.iter().filter(|wip| wip.work_id == *id).collect();
            let latest =
                |at: fn(&WipData) -> Option<Timestamp>| own.iter().filter_map(|wip| at(wip)).max();
            json!({
                "id": id,
                "queue": queue.as_str(),
                "localConcurrency": own.len(),
                "batchSize": options.batch_size,
                "pollingIntervalSeconds": options.polling_interval.as_secs_f64(),
                "active": own.iter().map(|wip| wip.count).sum::<usize>(),
                "lastFetchedOn": latest(|wip| wip.last_fetched_on),
                "lastJobEndedOn": latest(|wip| wip.last_job_ended_on),
                "lastErrorOn": latest(|wip| wip.last_error_on),
                "options": recorded_work_options(options),
            })
        })
        .collect()
}

/// The work options worth recording, named as pg-boss names them; unset ones are left out.
fn recorded_work_options(options: &WorkOptions) -> Value {
    let filter = &options.filter;
    let mut recorded = serde_json::Map::new();
    let mut record = |key: &str, value: Option<Value>| {
        if let Some(value) = value {
            recorded.insert(key.to_string(), value);
        }
    };
    record(
        "minPriority",
        filter.min_priority.map(Value::from),
    );
    record(
        "maxPriority",
        filter.max_priority.map(Value::from),
    );
    record(
        "localGroupConcurrency",
        options
            .local_group_concurrency
            .as_ref()
            .map(group_concurrency),
    );
    record(
        "groupConcurrency",
        filter.group_concurrency.as_ref().map(group_concurrency),
    );
    record(
        "heartbeatRefreshSeconds",
        options
            .heartbeat_refresh
            .map(|every| every.as_secs_f64().into()),
    );
    record(
        "transactionTimeoutSeconds",
        options
            .transaction_timeout
            .map(|timeout| timeout.as_secs_f64().into()),
    );
    record(
        "notifyPollingIntervalSeconds",
        Some(options.notify_polling_interval.as_secs_f64().into()),
    );
    record(
        "burstWhenBatchFull",
        options.burst_when_batch_full.then_some(Value::Bool(true)),
    );
    Value::Object(recorded)
}

/// A group limit as pg-boss writes it: a number, or the default with its tiers.
fn group_concurrency(limits: &GroupConcurrency) -> Value {
    match limits.tiers.is_empty() {
        true => json!(limits.default),
        false => json!({"default": limits.default, "tiers": limits.tiers}),
    }
}

/// The options this client runs with, named as pg-boss names them, never connection details.
fn recorded_config(boss: &PgBoss) -> Value {
    let mut config = configured_options(boss);
    if let (Some(attempt), Value::Object(map)) = (
        boss.registration().retried_start(),
        &mut config,
    ) {
        map.insert("startAttempt".into(), json!(attempt));
    }
    config
}

/// The configured options, as pg-boss names them.
fn configured_options(boss: &PgBoss) -> Value {
    let settings = boss.settings();
    json!({
        "adapter": sql::DRIVER,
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
        "bamIntervalSeconds": seconds(settings.bam_interval),
        "cronMonitorIntervalSeconds": seconds(settings.cron_interval),
        "clockMonitorIntervalSeconds": seconds(settings.clock_monitor_interval),
        "reindex": crate::nurse::configured_options(boss).is_some(),
        "reindexIntervalSeconds": seconds(crate::nurse::configured_interval(boss)),
        "monitorVacuum": settings.monitor_vacuum,
        "createSchema": settings.create_schema,
        "max": settings.max_connections,
        "warningSlowQuerySeconds": settings.warning_slow_query.as_secs_f64(),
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

struct InstanceRow {
    id: InstanceId,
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
    crash_restarts_since: Option<Timestamp>,
    started_on: Timestamp,
    heartbeat_on: Timestamp,
    stopped_on: Option<Timestamp>,
    live: bool,
}

from_row!(InstanceRow {
    id,
    name,
    host,
    pid,
    version,
    node_version,
    application_name,
    heartbeat_seconds,
    supervise,
    schedule,
    migrate,
    persist_queue_stats,
    persist_warnings,
    pool_max,
    pool_total,
    pool_idle,
    pool_waiting,
    workers,
    metrics,
    config,
    crash_restarts,
    crash_restarts_since,
    started_on,
    heartbeat_on,
    stopped_on,
    live,
});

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
        let rows: Vec<InstanceRow> = Statement::new(plan::get_instances(self.schema()))
            .bind(query.after)
            .bind(i64::from(query.limit))
            .fetch_all(&mut self.pool())
            .await?;
        if let (Some(after), true) = (query.after, rows.is_empty()) {
            let exists: bool = Statement::new(plan::instance_exists(self.schema()))
                .bind(after)
                .fetch_scalar(&mut self.pool())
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
    pub fn instance_id(&self) -> InstanceId {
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
        if let Err(error) = Statement::new(sql).execute(&mut boss.pool()).await {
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

    fn wip(work_id: WorkerId, count: usize, fetched_seconds: Option<i64>) -> WipData {
        WipData {
            id: WorkerId::random(),
            work_id,
            name: QueueName::try_from("orders").unwrap(),
            state: crate::events::WorkerState::Active,
            count,
            created_on: Timestamp::now(),
            last_fetched_on: fetched_seconds.and_then(Timestamp::from_unix_seconds),
            last_job_started_on: None,
            last_job_ended_on: None,
            last_job_duration: None,
            last_error: None,
            last_error_on: None,
        }
    }

    #[test]
    fn folds_the_loops_of_each_work_call() {
        let (work, other) = (WorkerId::random(), WorkerId::random());
        let options = WorkOptions::builder()
            .batch_size(5)
            .local_concurrency(2)
            .build()
            .unwrap();
        let queue = QueueName::try_from("orders").unwrap();
        let works = vec![(work, queue, options)];
        let loops = [
            wip(work, 2, Some(10)),
            wip(work, 1, Some(20)),
            wip(other, 9, Some(30)),
        ];

        let folded = fold_workers(&works, &loops);
        let entry = &folded[0];
        assert_eq!(folded.as_array().map(Vec::len), Some(1));
        assert_eq!(entry["id"], json!(work));
        assert_eq!(entry["localConcurrency"], json!(2));
        assert_eq!(entry["batchSize"], json!(5));
        assert_eq!(
            entry["pollingIntervalSeconds"],
            json!(2.0)
        );
        assert_eq!(entry["active"], json!(3));
        assert_eq!(
            entry["lastFetchedOn"],
            json!(Timestamp::from_unix_seconds(20))
        );
        assert_eq!(entry["lastErrorOn"], Value::Null);
        assert_eq!(
            entry["options"],
            json!({"notifyPollingIntervalSeconds": 30.0})
        );
    }

    #[test]
    fn records_only_the_work_options_set() {
        let options = WorkOptions::builder()
            .min_priority(1)
            .burst_when_batch_full(true)
            .local_group_concurrency(GroupConcurrency::new(3).unwrap())
            .build()
            .unwrap();
        let recorded = recorded_work_options(&options);
        assert_eq!(recorded["minPriority"], json!(1));
        assert_eq!(
            recorded["burstWhenBatchFull"],
            json!(true)
        );
        assert_eq!(
            recorded["localGroupConcurrency"],
            json!(3)
        );
        assert!(recorded.get("maxPriority").is_none());
    }

    #[test]
    fn recounts_a_second_after_a_row_goes_quiet() {
        let now = Timestamp::now();
        let soon = now.saturating_add(std::time::Duration::from_secs(30));
        assert_eq!(
            recount_delay(soon, now),
            std::time::Duration::from_secs(31)
        );
        assert_eq!(
            recount_delay(
                now.saturating_sub(std::time::Duration::from_secs(5)),
                now
            ),
            RECOUNT_MIN_DELAY
        );
    }
}

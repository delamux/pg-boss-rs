use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use crate::{
    Error,
    adapters::sql::{self, PgPool},
    db::{Database, Statement},
    domain::{
        Queue, QueueName, SchemaName, SchemaSetup, StartOptions, WarningType,
        defaults::SCHEMA_VERSION,
        lifecycle::{is_newer_schema, start_retry_delay},
    },
    events::EventSource,
    maintenance::notifier,
    maintenance::supervisor,
    plans::notify,
    rt::{self, Notify, Task, watch},
    schema::contractor,
    sync::{Locked, Shared},
    work::worker::WorkerHandle,
};

const MAX_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);
const DEFAULT_INTERVAL: Duration = Duration::from_secs(60);
/// Longest cron interval: a pass must run more than once a minute so no minute is missed.
const MAX_CRON_INTERVAL: Duration = Duration::from_secs(45);
/// Shortest BAM interval: a turn to run deferred migration commands is claimed at most this often.
const MIN_BAM_INTERVAL: Duration = Duration::from_secs(10);
/// Longest clock monitor interval.
const MAX_CLOCK_MONITOR_INTERVAL: Duration = Duration::from_secs(600);
/// Shortest LISTEN/NOTIFY heartbeat interval and timeout.
const MIN_NOTIFY_HEARTBEAT: Duration = Duration::from_millis(100);
/// Shortest interval anything runs at.
const MIN_INTERVAL: Duration = Duration::from_secs(1);
/// `application_name` of the connections a client opens itself, as upstream reports it.
const DEFAULT_APPLICATION_NAME: &str = "pgboss";
/// Longest retention, in days, for persisted warnings and queue stats.
const MAX_RETENTION_DAYS: u32 = 365;
const SECONDS_PER_DAY: u64 = 86_400;
const DEFAULT_QUEUE_STAT_RETENTION_DAYS: u32 = 7;
/// Waiting jobs past which a queue without its own threshold raises a backlog warning.
const DEFAULT_WARNING_QUEUE_SIZE: u32 = 10_000;

/// What a client runs besides the calls made on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Settings {
    pub(crate) migrate: bool,
    pub(crate) bam: bool,
    pub(crate) create_schema: bool,
    pub(crate) allow_schema_case_variant: bool,
    pub(crate) bam_interval: Duration,
    pub(crate) max_connections: Option<u32>,
    pub(crate) supervise: bool,
    pub(crate) schedule: bool,
    pub(crate) listen: bool,
    pub(crate) supervise_interval: Duration,
    pub(crate) monitor_interval: Duration,
    pub(crate) maintenance_interval: Duration,
    pub(crate) queue_cache_interval: Duration,
    pub(crate) cron_interval: Duration,
    pub(crate) flow_interval: Duration,
    pub(crate) persist_queue_stats: bool,
    pub(crate) queue_stat_retention_days: u32,
    pub(crate) persist_warnings: bool,
    pub(crate) warning_retention_days: u32,
    pub(crate) warning_queue_size: u32,
    pub(crate) warning_slow_query: Duration,
    pub(crate) clock_monitor_interval: Duration,
    pub(crate) notify_heartbeat_interval: Duration,
    pub(crate) notify_heartbeat_timeout: Duration,
    pub(crate) monitor_vacuum: bool,
    pub(crate) register_instance: bool,
    pub(crate) spies: bool,
    pub(crate) instance_heartbeat: Duration,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            migrate: true,
            bam: true,
            create_schema: true,
            allow_schema_case_variant: false,
            bam_interval: crate::domain::BAM_INTERVAL,
            max_connections: None,
            supervise: true,
            schedule: true,
            listen: true,
            supervise_interval: DEFAULT_INTERVAL,
            monitor_interval: DEFAULT_INTERVAL,
            maintenance_interval: MAX_INTERVAL,
            queue_cache_interval: DEFAULT_INTERVAL,
            cron_interval: Duration::from_secs(30),
            flow_interval: Duration::from_secs(5),
            persist_queue_stats: false,
            queue_stat_retention_days: DEFAULT_QUEUE_STAT_RETENTION_DAYS,
            persist_warnings: false,
            warning_retention_days: MAX_RETENTION_DAYS,
            warning_queue_size: DEFAULT_WARNING_QUEUE_SIZE,
            warning_slow_query: Duration::from_secs(30),
            monitor_vacuum: true,
            clock_monitor_interval: Duration::from_secs(600),
            notify_heartbeat_interval: Duration::from_secs(10),
            notify_heartbeat_timeout: Duration::from_secs(5),
            register_instance: true,
            spies: false,
            instance_heartbeat: Duration::from_secs(30),
        }
    }
}

/// How often handles told to stop without waiting are checked for having ended.
const REAP_EVERY: Duration = Duration::from_millis(100);

/// Entry point to pg-boss: owns the connection pool and the schema it works in. Cheap to clone.
///
/// ```no_run
/// use pg_boss::PgBoss;
///
/// # async fn example() -> Result<(), pg_boss::Error> {
/// let boss = PgBoss::builder()
///     .connection_string("postgres://postgres:postgres@localhost/app")
///     .build()?;
/// boss.start().await?; // installs or migrates the schema, then starts maintenance
/// // send and work jobs, from this clone or any other
/// boss.stop().await?;
/// # Ok(()) }
/// ```
#[derive(Debug, Clone)]
pub struct PgBoss {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    db: Database,
    schema: SchemaName,
    settings: Settings,
    queues: RwLock<HashMap<QueueName, Queue>>,
    wakers: Mutex<HashMap<QueueName, Arc<Notify>>>,
    workers: Mutex<Vec<WorkerHandle>>,
    group_fetch: Mutex<crate::domain::group_fetch::GroupFetchState>,
    handler_batches: Mutex<crate::domain::HandlerBatches>,
    background: Mutex<Vec<Task<()>>>,
    shutdown: watch::Sender<bool>,
    started: AtomicBool,
    stopped: AtomicBool,
    listening: AtomicBool,
    drains: crate::work::drain::DrainBoard,
    registration: crate::maintenance::registrar::Registration,
    nurse: crate::maintenance::nurse::Nurse,
    events: crate::events::EventBus,
    activity: crate::activity::Activity,
    spies: crate::work::spy::Spies,
    bam_claim: Mutex<Option<crate::BamId>>,
    owns_pool: bool,
    /// Held while starting or stopping, so the two never interleave.
    lifecycle: rt::Mutex<()>,
    /// Set by a stop, so a start waiting between attempts gives up.
    start_cancelled: AtomicBool,
    start_retry: Notify,
    telemetry: crate::telemetry::Telemetry,
    clock: Arc<dyn crate::Clock>,
}

impl PgBoss {
    /// Starts building a client.
    pub fn builder() -> PgBossBuilder {
        PgBossBuilder::default()
    }

    /// Installs the pg-boss schema when it is missing, or migrates it when it is older, loads the
    /// queue cache, and starts the background tasks the client was built with: the supervisor,
    /// the cron scheduler and the LISTEN/NOTIFY listener. Makes one attempt; see
    /// [`PgBoss::start_with`] to try again on failure.
    ///
    /// Returns what it did to the schema: installed it, migrated it, or found it current. On a
    /// client already started, does nothing and returns [`SchemaSetup::Current`].
    pub async fn start(&self) -> Result<SchemaSetup, Error> {
        self.start_with(StartOptions::default()).await
    }

    /// Like [`PgBoss::start`], trying again while attempts remain: a database that is not up yet,
    /// or a schema another process is still migrating, gets the remaining attempts. A
    /// configuration pg-boss refuses fails at once, and so does a start that a [`PgBoss::stop`]
    /// interrupts between attempts. The first failure raises a `start_retry` warning event.
    pub async fn start_with(&self, options: StartOptions) -> Result<SchemaSetup, Error> {
        let _turn = self.inner.lifecycle.lock().await;
        if self.inner.started.load(Ordering::SeqCst) {
            return Ok(SchemaSetup::Current);
        }
        self.inner.start_cancelled.store(false, Ordering::SeqCst);
        let mut attempt = 1;
        loop {
            let error = match self.start_once(attempt).await {
                Ok(previous) => return Ok(SchemaSetup::from_previous(previous)),
                Err(error) => error,
            };
            if attempt >= options.max_attempts() || error.is_configuration() {
                return Err(error);
            }
            if attempt == 1 {
                self.warn_start_retry(options.max_attempts(), &error);
            }
            if !self.wait_to_retry_start(start_retry_delay(attempt)).await {
                return Err(error);
            }
            attempt += 1;
        }
    }

    /// One start attempt, `attempt` counted from 1.
    async fn start_once(&self, attempt: u32) -> Result<Option<i32>, Error> {
        let previous = if self.inner.settings.migrate {
            let setup = contractor::Setup {
                create_schema: self.inner.settings.create_schema,
                allow_case_variant: self.inner.settings.allow_schema_case_variant,
            };
            contractor::start(self.db(), self.schema(), setup).await?
        } else {
            contractor::assert_installed(self.db(), self.schema()).await?
        };
        self.warn_if_schema_newer(previous);
        if self.inner.telemetry.enabled() {
            let database: String = Statement::new("SELECT current_database()")
                .fetch_scalar(&mut self.pool())
                .await?;
            self.inner.telemetry.set_database(&database);
        }
        self.refresh_queue_cache().await?;
        self.inner.stopped.store(false, Ordering::SeqCst);
        self.inner.shutdown.send_replace(false);
        if self.inner.settings.register_instance {
            self.registration().set_start_attempt(attempt);
            crate::maintenance::registrar::register(self).await;
        }
        if !self.inner.started.swap(true, Ordering::SeqCst) {
            self.spawn_background();
        }
        Ok(previous)
    }

    /// Waits before the next start attempt. False when a stop cancelled the start meanwhile.
    async fn wait_to_retry_start(&self, wait: Duration) -> bool {
        let cancelled = self.inner.start_retry.notified();
        let mut cancelled = std::pin::pin!(cancelled);
        cancelled.as_mut().enable();
        if self.inner.start_cancelled.load(Ordering::SeqCst) {
            return false;
        }
        rt::select! {
            () = rt::sleep(wait) => !self.inner.start_cancelled.load(Ordering::SeqCst),
            () = cancelled => false,
        }
    }

    /// Raised once per start, on the first failure: an outage would otherwise repeat it each try.
    fn warn_start_retry(&self, attempts: u32, error: &Error) {
        let message = format!(
            "start() failed and will try again, up to {} more times: {error}",
            attempts - 1
        );
        let data = serde_json::json!({
            "type": WarningType::StartRetry.as_str(),
            "attempts": attempts,
            "error": error.to_string(),
        });
        self.inner
            .events
            .warning(&WarningType::StartRetry, message, data);
    }

    /// Warns when the database runs a newer schema than this crate uses, as during a rolling
    /// upgrade or after a rollback: the SQL still works there, without what the newer versions
    /// added.
    fn warn_if_schema_newer(&self, stored: Option<i32>) {
        if !is_newer_schema(stored, SCHEMA_VERSION) {
            return;
        }
        let stored = stored.unwrap_or_default();
        let message = format!(
            "The database has pg-boss schema version {stored}, newer than version {SCHEMA_VERSION} that this release of pg-boss uses. This instance runs on it without honoring what the newer versions added. Upgrade pg-boss on every instance to match."
        );
        let data = serde_json::json!({
            "type": WarningType::SchemaNewer.as_str(),
            "schemaVersion": stored,
            "releaseSchemaVersion": SCHEMA_VERSION,
        });
        self.inner
            .events
            .warning(&WarningType::SchemaNewer, message, data);
    }

    /// Stops gracefully with the default 30 second timeout; see [`PgBoss::stop_with`].
    pub async fn stop(&self) -> Result<(), Error> {
        self.stop_with(crate::domain::StopOptions::default()).await
    }

    /// Stops the workers and background tasks. Handlers and a running deferred migration command
    /// get the options' grace to finish; past it, held jobs fail with "pg-boss shut down while
    /// active" and the command is cancelled. Closes a pool the client opened when asked to.
    ///
    /// A start waiting between attempts gives up first. Stopping a stopped client does nothing,
    /// except close an owned pool that an earlier stop left open.
    pub async fn stop_with(&self, options: crate::domain::StopOptions) -> Result<(), Error> {
        self.inner.start_cancelled.store(true, Ordering::SeqCst);
        self.inner.start_retry.notify_waiters();
        let _turn = self.inner.lifecycle.lock().await;
        if self.inner.stopped.load(Ordering::SeqCst) {
            if options.closes() && self.inner.owns_pool && !self.pool().is_closed() {
                sql::close(self.pool()).await;
            }
            return Ok(());
        }
        let deadline = rt::Instant::now() + options.grace();
        self.inner.stopped.store(true, Ordering::SeqCst);
        for worker in self.take_workers(|_| true) {
            worker.stop_by(self, Some(deadline)).await;
        }
        self.inner.shutdown.send_replace(true);
        let mut tasks = std::mem::take(&mut *self.inner.background.locked());
        let finished = async {
            for task in &mut tasks {
                if let Err(error) = task.await {
                    tracing::error!(%error, "background task ended abnormally");
                }
            }
        };
        if rt::timeout_at(deadline, finished).await.is_err() {
            self.cancel_bam().await;
            tasks.iter().for_each(Task::abort);
        }
        if self.inner.settings.register_instance {
            crate::maintenance::registrar::stop(self).await;
        }
        if options.closes() && self.inner.owns_pool {
            sql::close(self.pool()).await;
        }
        self.inner.telemetry.unobserve_queues();
        self.inner.started.store(false, Ordering::SeqCst);
        self.inner.events.emit(crate::events::Event::Stopped);
        Ok(())
    }

    /// Cancels the deferred migration command this client is running, if any. The row stays in
    /// progress and is claimed again once its liveness grace passes.
    async fn cancel_bam(&self) {
        let Some(id) = *self.inner.bam_claim.locked() else {
            return;
        };
        let cancelled = Statement::new(crate::plans::migrations::bam::cancel_command())
            .bind(id.to_string())
            .fetch_scalar::<bool>(&mut self.pool())
            .await;
        if let Err(error) = cancelled {
            self.inner.events.error(EventSource::Bam, &error);
        }
    }

    pub(crate) fn set_bam_claim(&self, claim: Option<crate::BamId>) {
        *self.inner.bam_claim.locked() = claim;
    }

    /// The schema this client works in.
    pub fn schema(&self) -> &SchemaName {
        &self.inner.schema
    }

    /// The connection pool this client uses.
    pub fn pool(&self) -> &PgPool {
        self.inner.db.pool()
    }

    pub(crate) fn db(&self) -> &Database {
        &self.inner.db
    }

    pub(crate) fn registration(&self) -> &crate::maintenance::registrar::Registration {
        &self.inner.registration
    }

    pub(crate) fn nurse(&self) -> &crate::maintenance::nurse::Nurse {
        &self.inner.nurse
    }

    /// Each `work` call's id, queue and options.
    pub(crate) fn worker_summaries(
        &self,
    ) -> Vec<(
        crate::WorkerId,
        QueueName,
        crate::WorkOptions,
    )> {
        self.inner
            .workers
            .locked()
            .iter()
            .map(|worker| {
                (
                    worker.id,
                    worker.name.clone(),
                    worker.options.clone(),
                )
            })
            .collect()
    }

    pub(crate) fn settings(&self) -> &Settings {
        &self.inner.settings
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.inner.stopped.load(Ordering::SeqCst)
    }

    pub(crate) fn shutdown_signal(&self) -> watch::Receiver<bool> {
        self.inner.shutdown.subscribe()
    }

    pub(crate) fn set_listening(&self, listening: bool) {
        self.inner.listening.store(listening, Ordering::SeqCst);
    }

    /// Subscribes to what this client reports as it runs: background errors, warnings, worker
    /// progress, and its stop. Each subscriber gets every event sent after it subscribed.
    pub fn events(&self) -> crate::events::EventStream {
        self.inner.events.subscribe()
    }

    /// Progress of this client's worker loops.
    pub fn wip(&self) -> Vec<crate::events::WipData> {
        self.inner.events.wip()
    }

    /// Whether a supervision pass is running.
    pub fn is_maintaining(&self) -> bool {
        self.inner
            .activity
            .is_running(crate::activity::Pass::Maintenance)
    }

    /// Whether deferred migration commands are running.
    pub fn is_bam_working(&self) -> bool {
        self.inner.activity.is_running(crate::activity::Pass::Bam)
    }

    /// Whether a flow resolution pass is running.
    pub fn is_resolving_flow(&self) -> bool {
        self.inner.activity.is_running(crate::activity::Pass::Flow)
    }

    /// Whether the clock skew check is running.
    pub fn is_checking_skew(&self) -> bool {
        self.inner
            .activity
            .is_running(crate::activity::Pass::ClockCheck)
    }

    /// Whether a cron pass is running.
    pub fn is_timekeeping(&self) -> bool {
        self.inner
            .activity
            .is_running(crate::activity::Pass::Timekeeping)
    }

    /// The spy of a queue, created on first use. Needs `enable_spies(true)`; meant for tests.
    pub fn spy(&self, name: &str) -> Result<std::sync::Arc<crate::work::spy::JobSpy>, Error> {
        let name = QueueName::try_from(name)?;
        self.inner
            .settings
            .spies
            .then(|| self.inner.spies.get_or_create(&name))
            .ok_or(Error::InvalidOption {
                option: "spies",
                rule: "must be enabled with enable_spies(true) to use spy",
            })
    }

    /// Clears every spy's records and pending waits.
    pub fn clear_spies(&self) {
        self.inner.spies.clear();
    }

    /// The spy of a queue, if spies are on and one was asked for.
    pub(crate) fn watching_spy(
        &self,
        name: &QueueName,
    ) -> Option<std::sync::Arc<crate::work::spy::JobSpy>> {
        self.inner
            .settings
            .spies
            .then(|| self.inner.spies.get(name))
            .flatten()
    }

    /// Records a job just sent as created, from what was sent: reading it back could find a
    /// worker woken by the send already holding it, and the created state would never show.
    pub(crate) fn spy_created(
        &self,
        name: &QueueName,
        id: crate::JobId,
        data: Option<&serde_json::Value>,
    ) {
        let Some(spy) = self.watching_spy(name) else {
            return;
        };
        spy.record(crate::work::spy::SpyJob {
            id,
            name: name.clone(),
            data: data
                .cloned()
                .unwrap_or_else(|| serde_json::Value::Object(Default::default())),
            state: crate::work::spy::SpyState::Created,
            output: None,
        });
    }

    /// Records jobs on their queue's spy as they now stand, mapping database states to spy ones;
    /// states with no spy equivalent, such as retry, are skipped.
    pub(crate) async fn spy_on(&self, name: &QueueName, ids: &[crate::JobId]) {
        let Some(spy) = self.watching_spy(name) else {
            return;
        };
        for id in ids {
            let Ok(Some(details)) = self.find_job(name.as_str(), *id).await else {
                continue;
            };
            let state = match details.state() {
                crate::domain::JobState::Created => Some(crate::work::spy::SpyState::Created),
                crate::domain::JobState::Active => Some(crate::work::spy::SpyState::Active),
                crate::domain::JobState::Completed => Some(crate::work::spy::SpyState::Completed),
                crate::domain::JobState::Failed => Some(crate::work::spy::SpyState::Failed),
                crate::domain::JobState::Retry | crate::domain::JobState::Cancelled => None,
            };
            let Some(state) = state else {
                continue;
            };
            spy.record(crate::work::spy::SpyJob {
                id: *id,
                name: name.clone(),
                data: details.job().data().clone(),
                state,
                output: details.output().cloned(),
            });
        }
    }

    pub(crate) fn activity(&self) -> &crate::activity::Activity {
        &self.inner.activity
    }

    pub(crate) fn telemetry(&self) -> &crate::telemetry::Telemetry {
        &self.inner.telemetry
    }

    /// The wall clock this client reads.
    pub(crate) fn clock(&self) -> &dyn crate::Clock {
        self.inner.clock.as_ref()
    }

    pub(crate) fn event_bus(&self) -> &crate::events::EventBus {
        &self.inner.events
    }

    pub(crate) fn drains(&self) -> &crate::work::drain::DrainBoard {
        &self.inner.drains
    }

    pub(crate) fn notify_active(&self, name: &QueueName) -> bool {
        self.inner.listening.load(Ordering::SeqCst)
            && self.cached_queue(name).is_some_and(|queue| queue.notify())
    }

    fn spawn_background(&self) {
        let settings = self.inner.settings;
        let tasks = [
            settings.listen.then(|| notifier::spawn(self.clone())),
            settings.supervise.then(|| supervisor::spawn(self.clone())),
            Some(spawn_cache_refresh(self.clone())),
            Some(every_until_shutdown(
                self.clone(),
                crate::events::WIP_EVERY,
                |boss| async move {
                    boss.event_bus().maybe_emit_wip();
                },
            )),
            settings
                .schedule
                .then(|| crate::maintenance::timekeeper::spawn(self.clone())),
            (settings.migrate && settings.bam).then(|| crate::schema::bam::spawn(self.clone())),
            settings
                .schedule
                .then(|| crate::maintenance::timekeeper::spawn_clock_monitor(self.clone())),
            settings
                .supervise
                .then(|| spawn_flow_resolver(self.clone())),
            settings
                .register_instance
                .then(|| crate::maintenance::registrar::spawn(self.clone())),
        ];
        self.inner
            .background
            .locked()
            .extend(tasks.into_iter().flatten());
    }

    pub(crate) fn add_worker(&self, worker: WorkerHandle) {
        self.inner.workers.locked().push(worker);
    }

    pub(crate) fn take_workers(
        &self,
        matches: impl Fn(&WorkerHandle) -> bool,
    ) -> Vec<WorkerHandle> {
        let mut workers = self.inner.workers.locked();
        let (taken, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut *workers)
            .into_iter()
            .partition(|worker| matches(worker));
        *workers = kept;
        taken
    }

    /// Takes out a queue's loops: all of them, or those `id` names (a `work` call or one loop).
    pub(crate) fn take_loops(
        &self,
        name: &QueueName,
        id: Option<crate::WorkerId>,
    ) -> Vec<WorkerHandle> {
        let mut workers = self.inner.workers.locked();
        let taken = workers
            .iter_mut()
            .filter(|worker| &worker.name == name)
            .filter_map(|worker| worker.split_off(id.unwrap_or(worker.id)))
            .collect();
        workers.retain(|worker| !worker.is_empty());
        taken
    }

    /// Puts back handles told to stop, and removes them once their loops end, so a stop meanwhile
    /// still waits for them.
    pub(crate) fn release_stopping(&self, handles: Vec<WorkerHandle>) {
        if handles.is_empty() {
            return;
        }
        handles.iter().for_each(WorkerHandle::signal_stop);
        self.inner.workers.locked().extend(handles);
        let boss = self.clone();
        let reaper = rt::spawn(async move {
            loop {
                boss.take_workers(|worker| worker.is_stopping() && worker.is_finished());
                let pending = boss
                    .inner
                    .workers
                    .locked()
                    .iter()
                    .any(WorkerHandle::is_stopping);
                if !pending {
                    return;
                }
                rt::sleep(REAP_EVERY).await;
            }
        });
        self.inner.background.locked().push(reaper);
    }

    /// Wakes the loops `id` names: one loop, or every loop of a `work` call.
    pub(crate) fn wake_worker(&self, id: crate::WorkerId) {
        self.inner
            .workers
            .locked()
            .iter()
            .filter(|worker| worker.answers_to(id))
            .for_each(|worker| worker.wake(id));
    }

    /// Runs `f` on the group fetch state: hop cursors and full scan timers.
    pub(crate) fn with_group_fetch<T>(
        &self,
        f: impl FnOnce(&mut crate::domain::group_fetch::GroupFetchState) -> T,
    ) -> T {
        f(&mut self.inner.group_fetch.locked())
    }

    /// Runs `f` on the transactional batches this process has open.
    pub(crate) fn with_handler_batches<T>(
        &self,
        f: impl FnOnce(&mut crate::domain::HandlerBatches) -> T,
    ) -> T {
        f(&mut self.inner.handler_batches.locked())
    }

    pub(crate) fn cached_queue(&self, name: &QueueName) -> Option<Queue> {
        self.inner.queues.reading().get(name).cloned()
    }

    pub(crate) fn cache_queue(&self, queue: Queue) {
        self.inner
            .queues
            .writing()
            .insert(queue.name().clone(), queue);
    }

    pub(crate) fn evict_queue_cache(&self, name: &QueueName) {
        self.inner.queues.writing().remove(name);
    }

    pub(crate) fn replace_queue_cache(&self, fresh: Vec<Queue>) {
        *self.inner.queues.writing() = fresh
            .into_iter()
            .map(|queue| (queue.name().clone(), queue))
            .collect();
    }

    pub(crate) fn waker(&self, name: &QueueName) -> Arc<Notify> {
        self.inner
            .wakers
            .locked()
            .entry(name.clone())
            .or_default()
            .clone()
    }

    /// Wakes the queue's local workers once a write through `db` is committed: inside a caller's
    /// transaction it may still roll back, and the workers would not see it yet anyway.
    pub(crate) fn wake_workers_after(&self, db: &impl crate::db::Db, name: &QueueName) {
        if db.autocommits() {
            self.wake_workers(name);
        }
    }

    pub(crate) fn wake_workers(&self, name: &QueueName) {
        if let Some(waker) = self.inner.wakers.locked().get(name) {
            waker.notify_waiters();
        }
    }

    /// Wakes the local workers of queues that use LISTEN/NOTIFY, so they fetch what notifications
    /// lost while the listener was down would have announced.
    pub(crate) fn wake_notify_workers(&self) {
        self.inner
            .wakers
            .locked()
            .iter()
            .filter(|(name, _)| self.cached_queue(name).is_some_and(|queue| queue.notify()))
            .for_each(|(_, waker)| waker.notify_waiters());
    }

    /// Wakes every local worker, for changes that may touch any queue.
    pub(crate) fn wake_all_workers(&self) {
        self.inner
            .wakers
            .locked()
            .values()
            .for_each(|waker| waker.notify_waiters());
    }

    pub(crate) async fn notify_queue(&self, name: &QueueName) -> Result<(), Error> {
        Statement::new(notify::notify_queue(
            self.schema(),
            name,
        ))
        .execute(&mut self.pool())
        .await
        .map(drop)
    }
}

fn spawn_flow_resolver(boss: PgBoss) -> Task<()> {
    let every = boss.settings().flow_interval;
    crate::maintenance::claim_timer::spawn(
        boss,
        EventSource::Flow,
        every,
        every,
        |boss| async move {
            boss.resolve_flow_anchored()
                .await
                .map(|(_, anchor)| Some(anchor))
        },
    )
}

fn spawn_cache_refresh(boss: PgBoss) -> Task<()> {
    let every = boss.settings().queue_cache_interval;
    every_until_shutdown(boss, every, |boss| async move {
        if let Err(error) = boss.refresh_queue_cache().await {
            boss.event_bus().error(EventSource::QueueCache, &error);
        }
    })
}

/// Runs `tick` every `every` until the client stops. The first run waits one interval.
pub(crate) fn every_until_shutdown<F, Fut>(boss: PgBoss, every: Duration, tick: F) -> Task<()>
where
    F: Fn(PgBoss) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send,
{
    let mut shutdown = boss.shutdown_signal();
    rt::spawn(async move {
        while !*shutdown.borrow() {
            if rt::nap(every, &mut shutdown).await {
                tick(boss.clone()).await;
            }
        }
    })
}

enum Connection {
    Url(String),
    Pool(PgPool),
}

/// Builder for [`PgBoss`]. Needs a connection string or a pool.
#[derive(Default)]
pub struct PgBossBuilder {
    connection: Option<Connection>,
    schema: Option<String>,
    settings: Settings,
    instance_name: Option<String>,
    application_name: Option<String>,
    pub(crate) reindex: crate::maintenance::nurse::ReindexConfig,
    #[cfg(feature = "opentelemetry")]
    telemetry: crate::telemetry::TelemetryOptions,
    clock: Option<Arc<dyn crate::Clock>>,
}

impl PgBossBuilder {
    /// Postgres connection string, such as `postgres://user:pass@host/db`. The pool connects lazily.
    pub fn connection_string(mut self, url: impl Into<String>) -> Self {
        self.connection = Some(Connection::Url(url.into()));
        self
    }

    /// Most connections the pool opened from a connection string holds. Defaults to sqlx's 10.
    pub fn max_connections(mut self, max: u32) -> Self {
        self.settings.max_connections = Some(max);
        self
    }

    /// `application_name` the connections opened from a connection string report.
    pub fn application_name(mut self, name: impl Into<String>) -> Self {
        self.application_name = Some(name.into());
        self
    }

    /// How often an instance may claim the right to run deferred migration commands, at least 10
    /// seconds. Defaults to 60 seconds.
    pub fn bam_interval(mut self, interval: Duration) -> Self {
        self.settings.bam_interval = interval;
        self
    }

    /// Uses a pool the caller already owns.
    pub fn pool(mut self, pool: PgPool) -> Self {
        self.connection = Some(Connection::Pool(pool));
        self
    }

    /// Schema for the pg-boss tables. Defaults to `pgboss`.
    pub fn schema(mut self, name: impl Into<String>) -> Self {
        self.schema = Some(name.into());
        self
    }

    /// Whether `start` installs and migrates the schema. Defaults to true; when false, `start`
    /// fails unless the current schema version is already installed.
    pub fn migrate(mut self, migrate: bool) -> Self {
        self.settings.migrate = migrate;
        self
    }

    /// Whether installing creates the schema. Turn off when the role may not create schemas and
    /// the schema was made beforehand. Defaults to true.
    pub fn create_schema(mut self, create: bool) -> Self {
        self.settings.create_schema = create;
        self
    }

    /// Whether to install even though pg-boss is installed in a schema whose name differs only
    /// in case, such as one a Node.js client created quoted. Defaults to false.
    pub fn allow_schema_case_variant(mut self, allow: bool) -> Self {
        self.settings.allow_schema_case_variant = allow;
        self
    }

    /// Whether this client runs the deferred index builds migrations leave in the `bam` table,
    /// one interval-claimed batch at a time. Needs `migrate`. Defaults to true.
    pub fn bam(mut self, run: bool) -> Self {
        self.settings.bam = run;
        self
    }

    /// Whether this client runs maintenance: expiring jobs, counting queues and deleting old jobs.
    /// Defaults to true.
    pub fn supervise(mut self, supervise: bool) -> Self {
        self.settings.supervise = supervise;
        self
    }

    /// Whether this client sends the jobs of cron schedules. Defaults to true.
    pub fn schedule(mut self, schedule: bool) -> Self {
        self.settings.schedule = schedule;
        self
    }

    /// Whether workers are woken by LISTEN/NOTIFY on queues created with `notify`. Defaults to true.
    pub fn listen_notify(mut self, listen: bool) -> Self {
        self.settings.listen = listen;
        self
    }

    /// How often the LISTEN/NOTIFY listener checks that its session still listens. A lower value
    /// notices a silently dropped connection sooner, at the cost of more queries. Defaults to 10s.
    pub fn notify_heartbeat_interval(mut self, interval: Duration) -> Self {
        self.settings.notify_heartbeat_interval = interval;
        self
    }

    /// How long a listener heartbeat may take before the listener is set up again. Raise it on a
    /// loaded database. Defaults to 5s.
    pub fn notify_heartbeat_timeout(mut self, timeout: Duration) -> Self {
        self.settings.notify_heartbeat_timeout = timeout;
        self
    }

    /// How often the supervisor runs. Defaults to 60s.
    pub fn supervise_interval(mut self, interval: Duration) -> Self {
        self.settings.supervise_interval = interval;
        self
    }

    /// How often each queue is counted and its expired jobs failed. Defaults to 60s.
    pub fn monitor_interval(mut self, interval: Duration) -> Self {
        self.settings.monitor_interval = interval;
        self
    }

    /// How often each queue's old jobs are deleted. Defaults to 24h.
    pub fn maintenance_interval(mut self, interval: Duration) -> Self {
        self.settings.maintenance_interval = interval;
        self
    }

    /// How often the queue cache is reloaded. Defaults to 60s.
    pub fn queue_cache_interval(mut self, interval: Duration) -> Self {
        self.settings.queue_cache_interval = interval;
        self
    }

    /// How often cron schedules are checked, from 1 to 45 seconds. Defaults to 30s.
    pub fn cron_interval(mut self, interval: Duration) -> Self {
        self.settings.cron_interval = interval;
        self
    }

    /// Whether the monitor records a queue_stats snapshot of each queue on every pass, with
    /// throughput and latency, for `queue_stats` history. Defaults to false.
    pub fn persist_queue_stats(mut self, persist: bool) -> Self {
        self.settings.persist_queue_stats = persist;
        self
    }

    /// How long recorded queue stats are kept, in whole days from 1 to 365. Defaults to 7 days.
    pub fn queue_stat_retention(mut self, retention: Duration) -> Self {
        self.settings.queue_stat_retention_days = whole_days(retention);
        self
    }

    /// Whether warnings are also written to the warning table, for `warnings`. Defaults to
    /// false: they are only logged.
    pub fn persist_warnings(mut self, persist: bool) -> Self {
        self.settings.persist_warnings = persist;
        self
    }

    /// How long persisted warnings are kept, in whole days from 1 to 365. Defaults to 365 days.
    pub fn warning_retention(mut self, retention: Duration) -> Self {
        self.settings.warning_retention_days = whole_days(retention);
        self
    }

    /// Whether supervision watches vacuum health: warns when job table garbage is not being
    /// reclaimed (a pinned transaction horizon, or autovacuum turned off), and defers stats refreshes
    /// whose scans run long enough to hold autovacuum back. Defaults to true.
    pub fn monitor_vacuum(mut self, monitor: bool) -> Self {
        self.settings.monitor_vacuum = monitor;
        self
    }

    /// How long a supervision statement may run before a slow query warning. Defaults to 30s.
    pub fn warning_slow_query(mut self, threshold: Duration) -> Self {
        self.settings.warning_slow_query = threshold;
        self
    }

    /// How often the scheduler compares this host's clock with the database's, from 1 second to
    /// 10 minutes. Defaults to 10 minutes.
    pub fn clock_monitor_interval(mut self, interval: Duration) -> Self {
        self.settings.clock_monitor_interval = interval;
        self
    }

    /// Waiting jobs past which a queue without its own threshold raises a backlog warning.
    /// Defaults to 10000.
    pub fn warning_queue_size(mut self, size: u32) -> Self {
        self.settings.warning_queue_size = size;
        self
    }

    /// Whether [`PgBoss::spy`] works: spies record each job's created, active, completed and
    /// failed moments for tests to wait on. Defaults to false.
    pub fn enable_spies(mut self, enabled: bool) -> Self {
        self.settings.spies = enabled;
        self
    }

    /// Whether this client keeps a row in the instance table. Defaults to true.
    pub fn register_instance(mut self, register: bool) -> Self {
        self.settings.register_instance = register;
        self
    }

    /// How often this client refreshes its instance row. Defaults to 30s.
    pub fn instance_heartbeat(mut self, interval: Duration) -> Self {
        self.settings.instance_heartbeat = interval;
        self
    }

    /// Name recorded in the instance table, to tell clients on one host apart.
    pub fn instance_name(mut self, name: impl Into<String>) -> Self {
        self.instance_name = Some(name.into());
        self
    }

    /// How often blocked flow jobs are checked for completed dependencies. Defaults to 5s.
    pub fn flow_interval(mut self, interval: Duration) -> Self {
        self.settings.flow_interval = interval;
        self
    }

    /// How this client reports spans and metrics to OpenTelemetry. On by default, with the global
    /// providers, once the `opentelemetry` feature is enabled.
    #[cfg(feature = "opentelemetry")]
    pub fn opentelemetry(mut self, options: crate::telemetry::TelemetryOptions) -> Self {
        self.telemetry = options;
        self
    }

    /// The wall clock the client reads where it uses its own time rather than the database's. See
    /// [`crate::Clock`]. Defaults to [`crate::SystemClock`].
    pub fn clock(mut self, clock: Arc<dyn crate::Clock>) -> Self {
        self.clock = Some(clock);
        self
    }

    /// Validates the configuration and builds the client.
    pub fn build(self) -> Result<PgBoss, Error> {
        validate_intervals(&self.settings)?;
        validate_observability(&self.settings)?;
        self.reindex.validate()?;
        let schema = self
            .schema
            .map(SchemaName::try_from)
            .transpose()?
            .unwrap_or_default();
        let (pool, owns_pool) = match self.connection.ok_or(Error::MissingConnection)? {
            Connection::Url(url) => {
                let pool = sql::connect_lazy(
                    &url,
                    self.application_name
                        .as_deref()
                        .unwrap_or(DEFAULT_APPLICATION_NAME),
                    self.settings.max_connections,
                )?;
                (pool, true)
            }
            Connection::Pool(pool) => (pool, false),
        };
        let (shutdown, _) = watch::channel(false);
        #[cfg(feature = "opentelemetry")]
        let telemetry = crate::telemetry::Telemetry::new(&self.telemetry, schema.as_str());
        #[cfg(not(feature = "opentelemetry"))]
        let telemetry = crate::telemetry::Telemetry::default();
        Ok(PgBoss {
            inner: Arc::new(Inner {
                db: Database::new(pool),
                schema,
                settings: self.settings,
                queues: RwLock::default(),
                wakers: Mutex::default(),
                workers: Mutex::default(),
                group_fetch: Mutex::default(),
                handler_batches: Mutex::default(),
                background: Mutex::default(),
                shutdown,
                started: AtomicBool::new(false),
                stopped: AtomicBool::new(false),
                listening: AtomicBool::new(false),
                drains: crate::work::drain::DrainBoard::default(),
                registration: crate::maintenance::registrar::Registration::new(self.instance_name),
                nurse: crate::maintenance::nurse::Nurse::new(self.reindex),
                events: crate::events::EventBus::default(),
                activity: crate::activity::Activity::default(),
                spies: crate::work::spy::Spies::default(),
                bam_claim: Mutex::default(),
                owns_pool,
                lifecycle: rt::Mutex::default(),
                start_cancelled: AtomicBool::new(false),
                start_retry: Notify::new(),
                telemetry,
                clock: self.clock.unwrap_or_else(|| Arc::new(crate::SystemClock)),
            }),
        })
    }
}

fn validate_observability(settings: &Settings) -> Result<(), Error> {
    let retention = 1..=MAX_RETENTION_DAYS;
    let heartbeat = Duration::from_secs(1)..=MAX_INTERVAL;
    [
        (
            "queue_stat_retention",
            retention.contains(&settings.queue_stat_retention_days),
            "must be between 1 and 365 whole days",
        ),
        (
            "warning_retention",
            retention.contains(&settings.warning_retention_days),
            "must be between 1 and 365 whole days",
        ),
        (
            "warning_queue_size",
            settings.warning_queue_size > 0,
            "must be at least 1",
        ),
        (
            "instance_heartbeat",
            heartbeat.contains(&settings.instance_heartbeat),
            "must be between 1 second and 24 hours",
        ),
    ]
    .into_iter()
    .find(|(_, valid, _)| !valid)
    .map_or(Ok(()), |(option, _, rule)| {
        Err(Error::InvalidOption { option, rule })
    })
}

// The supervisor prunes by whole days, as pg-boss stores them, so a part day is dropped.
fn whole_days(retention: Duration) -> u32 {
    u32::try_from(retention.as_secs() / SECONDS_PER_DAY).unwrap_or(u32::MAX)
}

fn validate_intervals(settings: &Settings) -> Result<(), Error> {
    [
        (
            "supervise_interval",
            settings.supervise_interval,
        ),
        (
            "monitor_interval",
            settings.monitor_interval,
        ),
        (
            "maintenance_interval",
            settings.maintenance_interval,
        ),
        (
            "queue_cache_interval",
            settings.queue_cache_interval,
        ),
        ("cron_interval", settings.cron_interval),
        ("flow_interval", settings.flow_interval),
        ("bam_interval", settings.bam_interval),
    ]
    .into_iter()
    .find(|(_, interval)| !(MIN_INTERVAL..=MAX_INTERVAL).contains(interval))
    .map_or(Ok(()), |(option, _)| {
        Err(Error::InvalidOption {
            option,
            rule: "must be between 1 second and 24 hours",
        })
    })?;
    [
        (
            "cron_interval",
            settings.cron_interval <= MAX_CRON_INTERVAL,
            "must be between 1 and 45 seconds",
        ),
        (
            "bam_interval",
            settings.bam_interval >= MIN_BAM_INTERVAL,
            "must be at least 10 seconds",
        ),
        (
            "clock_monitor_interval",
            (MIN_INTERVAL..=MAX_CLOCK_MONITOR_INTERVAL).contains(&settings.clock_monitor_interval),
            "must be between 1 second and 10 minutes",
        ),
        (
            "notify_heartbeat_interval",
            settings.notify_heartbeat_interval >= MIN_NOTIFY_HEARTBEAT,
            "must be at least 100 milliseconds",
        ),
        (
            "notify_heartbeat_timeout",
            settings.notify_heartbeat_timeout >= MIN_NOTIFY_HEARTBEAT,
            "must be at least 100 milliseconds",
        ),
    ]
    .into_iter()
    .find(|(_, valid, _)| !valid)
    .map_or(Ok(()), |(option, _, rule)| {
        Err(Error::InvalidOption { option, rule })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cron_interval_over_45_seconds_is_refused() {
        let built = PgBoss::builder()
            .connection_string("postgres://localhost/db")
            .cron_interval(Duration::from_secs(46))
            .build();
        assert!(matches!(
            built,
            Err(Error::InvalidOption {
                option: "cron_interval",
                ..
            })
        ));
    }

    fn refused_option(builder: PgBossBuilder) -> Option<&'static str> {
        match builder.connection_string("postgres://localhost/db").build() {
            Err(Error::InvalidOption { option, .. }) => Some(option),
            _ => None,
        }
    }

    #[crate::rt::test]
    async fn a_bam_interval_under_ten_seconds_is_refused() {
        assert_eq!(
            refused_option(PgBoss::builder().bam_interval(Duration::from_secs(9))),
            Some("bam_interval")
        );
        assert_eq!(
            refused_option(PgBoss::builder().bam_interval(Duration::from_secs(10))),
            None
        );
    }

    #[crate::rt::test]
    async fn the_clock_monitor_interval_stays_within_ten_minutes() {
        assert_eq!(
            refused_option(PgBoss::builder().clock_monitor_interval(Duration::from_secs(601))),
            Some("clock_monitor_interval")
        );
        assert_eq!(
            refused_option(PgBoss::builder().clock_monitor_interval(Duration::from_millis(500))),
            Some("clock_monitor_interval")
        );
        assert_eq!(
            refused_option(PgBoss::builder().clock_monitor_interval(Duration::from_secs(600))),
            None
        );
    }

    #[crate::rt::test]
    async fn listener_heartbeats_need_a_positive_interval() {
        assert_eq!(
            refused_option(PgBoss::builder().notify_heartbeat_interval(Duration::ZERO)),
            Some("notify_heartbeat_interval")
        );
        assert_eq!(
            refused_option(PgBoss::builder().notify_heartbeat_timeout(Duration::from_millis(50))),
            Some("notify_heartbeat_timeout")
        );
    }

    #[test]
    fn build_without_connection_fails() {
        assert!(matches!(
            PgBoss::builder().build(),
            Err(Error::MissingConnection)
        ));
    }

    #[crate::rt::test]
    async fn build_rejects_invalid_schema() {
        let result = PgBoss::builder()
            .connection_string("postgres://localhost/db")
            .schema("Bad-Schema")
            .build();
        assert!(matches!(
            result,
            Err(Error::InvalidSchemaName(_))
        ));
    }

    #[crate::rt::test]
    async fn schema_defaults_to_pgboss() {
        let boss = PgBoss::builder()
            .connection_string("postgres://localhost/db")
            .build()
            .unwrap();
        assert_eq!(boss.schema().as_str(), "pgboss");
    }

    #[crate::rt::test]
    async fn rejects_intervals_out_of_range() {
        let result = PgBoss::builder()
            .connection_string("postgres://localhost/db")
            .monitor_interval(Duration::from_millis(10))
            .build();
        assert!(matches!(
            result,
            Err(Error::InvalidOption {
                option: "monitor_interval",
                ..
            })
        ));
    }

    #[crate::rt::test]
    async fn retentions_are_whole_days_up_to_a_year() {
        let day = Duration::from_secs(86_400);
        for (retention, valid) in [
            (Duration::from_secs(3_600), false),
            (day, true),
            (day * 365, true),
            (day * 366, false),
        ] {
            let built = PgBoss::builder()
                .connection_string("postgres://localhost/db")
                .queue_stat_retention(retention)
                .warning_retention(retention)
                .build();
            assert_eq!(built.is_ok(), valid, "{retention:?}");
            if !valid {
                assert!(matches!(
                    built,
                    Err(Error::InvalidOption {
                        option: "queue_stat_retention",
                        ..
                    })
                ));
            }
        }
    }
}

use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use chrono::Utc;
use serde_json::{Value, json};
use tokio::{sync::watch, task::JoinHandle, time::Instant};
use uuid::Uuid;

use crate::{
    PgBoss,
    domain::{
        FetchOptions, Job, JobResult, LocalGroups, QueueName, Settlement, WarningType, WorkOptions,
    },
    events::WorkerState,
};

/// Job ids a handler overrun warning lists.
const OVERRUN_SAMPLE_JOBS: usize = 10;
/// Least time between two written handler overrun warnings of one queue.
const OVERRUN_WRITE_EVERY: Duration = Duration::from_secs(60);
const MIN_SLEEP: Duration = Duration::from_millis(100);
const ERROR_NAME: &str = "Error";

/// Error a job handler returns to fail its jobs.
pub type HandlerError = Box<dyn std::error::Error + Send + Sync>;

pub(crate) type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
pub(crate) type Handler =
    Arc<dyn Fn(Vec<Job>) -> BoxFuture<Result<Reply, HandlerError>> + Send + Sync>;

/// What a handler returned for its batch.
pub(crate) enum Reply {
    /// One output for the whole batch, which completes.
    Batch(Value),
    /// An outcome per job.
    PerJob(Vec<JobResult>),
    /// The handler's transaction already completed the batch.
    Committed,
}

/// The tasks started by one `work` call.
#[derive(Debug)]
pub(crate) struct WorkerHandle {
    pub(crate) id: Uuid,
    pub(crate) name: QueueName,
    stop: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
    in_flight: InFlight,
}

/// Ids of the jobs a handle's loops hold, for a stop past its deadline to fail.
type InFlight = Arc<Mutex<std::collections::HashSet<Uuid>>>;

/// Output a job gets when a stop's deadline passes while its handler runs.
const SHUTDOWN_MESSAGE: &str = "pg-boss shut down while active";

impl WorkerHandle {
    pub(crate) fn spawn(
        boss: &PgBoss,
        name: QueueName,
        options: WorkOptions,
        handler: Handler,
    ) -> Self {
        let (stop, stopped) = watch::channel(false);
        let groups = Arc::new(Mutex::new(LocalGroups::default()));
        let in_flight = InFlight::default();
        let id = Uuid::new_v4();
        let tasks = (0..options.local_concurrency)
            .map(|_| {
                let drain_key = boss.drains().join(&name);
                boss.event_bus().join(drain_key, id, &name);
                let worker = Worker {
                    boss: boss.clone(),
                    name: name.clone(),
                    options: options.clone(),
                    handler: handler.clone(),
                    groups: groups.clone(),
                    drain_key,
                    in_flight: in_flight.clone(),
                };
                tokio::spawn(worker.run(stopped.clone()))
            })
            .collect();
        Self {
            id,
            name,
            stop,
            tasks,
            in_flight,
        }
    }

    /// Stops the loops and waits for their current batches to settle.
    pub(crate) async fn stop(self, boss: &PgBoss) {
        self.stop_by(boss, None).await;
    }

    /// Stops the loops and waits for their batches until `deadline`; past it, fails the jobs
    /// still held and ends their handlers.
    pub(crate) async fn stop_by(self, boss: &PgBoss, deadline: Option<tokio::time::Instant>) {
        self.stop.send_replace(true);
        let mut tasks = self.tasks;
        let finished = async {
            for task in &mut tasks {
                if let Err(error) = task.await {
                    tracing::error!(%error, queue = %self.name, "worker task ended abnormally");
                }
            }
        };
        let in_time = match deadline {
            Some(deadline) => tokio::time::timeout_at(deadline, finished).await.is_ok(),
            None => {
                finished.await;
                true
            }
        };
        if in_time {
            return;
        }
        let held: Vec<Uuid> = self
            .in_flight
            .lock()
            .map(|held| held.iter().copied().collect())
            .unwrap_or_default();
        if !held.is_empty() {
            let output = error_output(SHUTDOWN_MESSAGE);
            if let Err(error) = boss.fail(self.name.as_str(), &held, Some(output)).await {
                tracing::error!(%error, queue = %self.name, "failing jobs held at shutdown failed");
            }
        }
        tasks.iter().for_each(JoinHandle::abort);
    }
}

struct Worker {
    boss: PgBoss,
    name: QueueName,
    options: WorkOptions,
    handler: Handler,
    groups: Arc<Mutex<LocalGroups>>,
    drain_key: Uuid,
    in_flight: InFlight,
}

impl Worker {
    /// The next fetch: the worker's filter, minus groups at this handle's local limit.
    fn fetch_options(&self) -> FetchOptions {
        let mut filter = self.options.filter.clone();
        if let Some(limits) = &self.options.local_group_concurrency {
            let full = self
                .groups
                .lock()
                .map(|groups| groups.full(limits))
                .unwrap_or_default();
            filter.ignore_groups.extend(full);
        }
        FetchOptions {
            batch_size: self.options.batch_size,
            ignore_start_after: false,
            filter,
        }
    }

    /// Keeps the jobs within the local group limit and hands the rest back to the queue.
    async fn admit(&self, jobs: Vec<Job>) -> Vec<Job> {
        let Some(limits) = &self.options.local_group_concurrency else {
            return jobs;
        };
        let (allowed, excess) = match self.groups.lock() {
            Ok(mut groups) => groups.admit(jobs, limits),
            Err(_) => (jobs, Vec::new()),
        };
        if !excess.is_empty() {
            let ids: Vec<Uuid> = excess.iter().map(Job::id).collect();
            if let Err(error) = self.boss.restore(self.name.as_str(), &ids).await {
                tracing::error!(%error, queue = %self.name, "handing back jobs over the group limit failed");
            }
        }
        allowed
    }

    fn release(&self, jobs: &[Job]) {
        if self.options.local_group_concurrency.is_some()
            && let Ok(mut groups) = self.groups.lock()
        {
            groups.release(jobs);
        }
    }

    async fn run(self, mut stopped: watch::Receiver<bool>) {
        let waker = self.boss.waker(&self.name);
        let drains = self.boss.drains();
        let events = self.boss.event_bus();
        let key = self.drain_key;
        events.progress(key, |wip| {
            wip.state = WorkerState::Active
        });
        while !*stopped.borrow() {
            let started = Instant::now();
            let epoch = drains.epoch();
            let notified = waker.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let fetch = self
                .boss
                .fetch_untraced(self.name.as_str(), self.fetch_options())
                .await;
            events.progress(key, |wip| {
                wip.last_fetched_on = Some(Utc::now())
            });
            let fetched = match fetch {
                Ok(jobs) if jobs.is_empty() => 0,
                Ok(jobs) => {
                    let count = jobs.len();
                    let allowed = self.admit(jobs).await;
                    self.boss
                        .telemetry()
                        .consumed(self.name.as_str(), allowed.len());
                    if !allowed.is_empty() {
                        let groups: Vec<Job> = allowed
                            .iter()
                            .filter(|job| job.group_id().is_some())
                            .cloned()
                            .collect();
                        self.process(allowed).await;
                        self.release(&groups);
                    }
                    count
                }
                Err(error) => {
                    self.boss.event_bus().error("worker", &error);
                    0
                }
            };

            if fetched == 0 {
                drains.idle(key, epoch);
            } else if drains.draining() {
                continue;
            }

            let notify_active = self.boss.notify_active(&self.name);
            let remaining = self
                .options
                .next_delay(fetched, notify_active)
                .saturating_sub(started.elapsed());
            if remaining <= MIN_SLEEP || *stopped.borrow() {
                continue;
            }
            let due = match notify_active {
                true => self.boss.next_deferred_delay(&self.name).await,
                false => None,
            };
            let wait = due.map_or(remaining, |due| due.min(remaining));
            tokio::select! {
                () = tokio::time::sleep(wait) => {}
                () = &mut notified => {}
                _ = stopped.changed() => {}
            }
        }
        events.progress(key, |wip| {
            wip.state = WorkerState::Stopping
        });
        drains.leave(key);
        events.leave(key);
    }

    async fn process(&self, jobs: Vec<Job>) {
        let ids: Vec<Uuid> = jobs.iter().map(Job::id).collect();
        let limit = jobs.iter().map(Job::expire_in).max().unwrap_or_default();
        let heartbeat = jobs
            .iter()
            .filter_map(Job::heartbeat)
            .min()
            .map(|interval| {
                self.spawn_heartbeat(
                    ids.clone(),
                    self.options.heartbeat_refresh.unwrap_or(interval / 2),
                )
            });

        let batch = jobs.clone();
        if let Ok(mut held) = self.in_flight.lock() {
            held.extend(ids.iter().copied());
        }
        self.boss.spy_on(&self.name, &ids).await;
        let began = Instant::now();
        self.boss.event_bus().progress(self.drain_key, |wip| {
            wip.count = ids.len();
            wip.last_job_started_on = Some(Utc::now());
        });
        let span = self.boss.telemetry().process(self.name.as_str(), &jobs);
        let mut running = tokio::spawn(span.wrap((self.handler)(jobs)));
        let outcome = match tokio::time::timeout(limit, &mut running).await {
            Ok(Ok(result)) => result.map_err(|error| error_output(&error.to_string())),
            Ok(Err(join_error)) => Err(error_output(&format!(
                "handler panicked: {join_error}"
            ))),
            Err(_) => {
                running.abort();
                self.warn_overrun(&ids, limit).await;
                Err(error_output(&format!(
                    "handler execution exceeded {}s",
                    limit.as_secs()
                )))
            }
        };
        if let Some(beat) = heartbeat {
            beat.abort();
        }

        let outcome_error = outcome
            .as_ref()
            .err()
            .and_then(|output| output.get("message"))
            .and_then(Value::as_str)
            .map(String::from);
        let single = ids.len() == 1;
        let settling = async {
            match outcome {
                Ok(Reply::Batch(output)) => {
                    let output = single.then_some(output).filter(|value| !value.is_null());
                    (
                        self.boss
                            .complete(self.name.as_str(), &ids, output)
                            .await
                            .map(drop),
                        0,
                    )
                }
                Ok(Reply::Committed) => (Ok(()), 0),
                Ok(Reply::PerJob(results)) => {
                    let settlement = Settlement::of(&batch, results);
                    let failures = settlement.failures();
                    (
                        self.boss.settle_per_job(&self.name, settlement).await,
                        failures,
                    )
                }
                Err(output) => (
                    self.boss
                        .fail(self.name.as_str(), &ids, output)
                        .await
                        .map(drop),
                    ids.len(),
                ),
            }
        };
        let (settled, failures) = span.wrap(settling).await;
        span.finish(outcome_error.clone());
        if let Err(error) = settled {
            self.boss.event_bus().error("worker", &error);
        }
        if let Ok(mut held) = self.in_flight.lock() {
            ids.iter().for_each(|id| {
                held.remove(id);
            });
        }
        self.boss.spy_on(&self.name, &ids).await;
        let failure = outcome_error;
        self.boss.event_bus().progress(self.drain_key, |wip| {
            wip.count = 0;
            wip.last_job_ended_on = Some(Utc::now());
            wip.last_job_duration = Some(began.elapsed());
            if let Some(message) = failure {
                wip.last_error = Some(message);
                wip.last_error_on = wip.last_job_ended_on;
            }
        });
        self.boss.drains().settled(
            &self.name,
            ids.len() as u64,
            failures as u64,
        );
    }

    /// Reports a handler cancelled for outliving its jobs' expiry; written at most once a minute
    /// per queue, emitted every time.
    async fn warn_overrun(&self, ids: &[Uuid], limit: Duration) {
        let message = format!(
            "A handler on queue {} exceeded its timeout of {}s and was cancelled. Its jobs were failed",
            self.name,
            limit.as_secs()
        );
        let data = json!({
            "queue": self.name.as_str(),
            "instance": self.boss.instance_id(),
            "jobs": ids.iter().take(OVERRUN_SAMPLE_JOBS).collect::<Vec<_>>(),
            "expireInSeconds": limit.as_secs(),
        });
        match self.boss.event_bus().warning_due(
            format!("overrun:{}", self.name),
            OVERRUN_WRITE_EVERY,
        ) {
            true => {
                self.boss
                    .raise_warning(
                        WarningType::HandlerOverrun,
                        &message,
                        data,
                    )
                    .await
            }
            false => self.boss.event_bus().emit(crate::events::Event::Warning {
                kind: WarningType::HandlerOverrun.as_str().to_string(),
                message,
            }),
        }
    }

    fn spawn_heartbeat(&self, ids: Vec<Uuid>, every: Duration) -> JoinHandle<()> {
        let boss = self.boss.clone();
        let name = self.name.clone();
        let every = every.max(MIN_SLEEP);
        tokio::spawn(async move {
            let mut ticks = tokio::time::interval_at(Instant::now() + every, every);
            loop {
                ticks.tick().await;
                if let Err(error) = boss.touch(name.as_str(), &ids).await {
                    boss.event_bus().error("worker", &error);
                }
            }
        })
    }
}

fn error_output(message: &str) -> Value {
    json!({ "name": ERROR_NAME, "message": message })
}

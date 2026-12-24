use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use serde_json::{Value, json};

use crate::{
    Error, PgBoss,
    db::rows::{JobDetailsRow, JobRow},
    domain::{
        Allowance, Change, Circuit, Failure, FetchOptions, Job, JobAttempt, JobDetails, JobId,
        JobRefs, JobResult, LocalGroups, QueueName, Settlement, Timestamp, TokenBucket,
        WarningType, WorkOptions, WorkerId, group_fetch::Claimed,
    },
    domain::{BatchSignal, CancelReason, JobSignal},
    events::{Event, EventSource, WorkerState},
    rt::{self, Instant, Notify, Task, watch},
    sync::Locked,
};

/// Job ids a handler overrun warning lists.
const OVERRUN_SAMPLE_JOBS: usize = 10;
/// Least time between two written handler overrun warnings of one queue.
const OVERRUN_WRITE_EVERY: Duration = Duration::from_secs(60);
const MIN_SLEEP: Duration = Duration::from_millis(100);
/// Waits before a settle that lost its connection runs again, once each.
const SETTLE_RETRY_DELAYS: [Duration; 2] = [Duration::from_millis(250), Duration::from_secs(1)];
const ERROR_NAME: &str = "Error";

/// Error a job handler returns to fail its jobs.
pub type HandlerError = Box<dyn std::error::Error + Send + Sync>;

pub(crate) type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
pub(crate) type Handler<T = Job> =
    Arc<dyn Fn(Vec<T>) -> BoxFuture<Result<Reply, HandlerError>> + Send + Sync>;

/// What a worker hands its handler: jobs, or jobs with every stored field.
pub(crate) trait Fetched:
    Claimed + TryFrom<Self::Row, Error = Error> + Send + Sync + 'static
{
    type Row: crate::db::FromRow + Send;
    /// Whether the fetch reads every stored field.
    const DETAILS: bool;
    fn job_mut(&mut self) -> &mut Job;
}

impl Fetched for Job {
    type Row = JobRow;
    const DETAILS: bool = false;
    fn job_mut(&mut self) -> &mut Job {
        self
    }
}

impl Fetched for JobDetails {
    type Row = JobDetailsRow;
    const DETAILS: bool = true;
    fn job_mut(&mut self) -> &mut Job {
        &mut self.job
    }
}

/// What a handler returned for its batch.
pub(crate) enum Reply {
    /// One output for the whole batch, which completes.
    Batch(Value),
    /// An outcome per job.
    PerJob(Vec<JobResult>),
    /// The handler's transaction already completed the batch.
    Committed,
}

/// The loops started by one `work` call.
#[derive(Debug)]
pub(crate) struct WorkerHandle {
    pub(crate) id: WorkerId,
    pub(crate) name: QueueName,
    pub(crate) options: WorkOptions,
    loops: Vec<WorkerLoop>,
    in_flight: InFlight,
}

/// One fetch loop of a `work` call, with its own stop signal and waker.
#[derive(Debug)]
struct WorkerLoop {
    id: WorkerId,
    stop: watch::Sender<bool>,
    task: Task<()>,
    waker: Arc<Notify>,
}

/// The jobs a handle's loops hold and their signals, for a stop past its deadline to fail.
type InFlight = Arc<Mutex<std::collections::HashMap<JobAttempt, JobSignal>>>;

/// Output a job gets when a stop's deadline passes while its handler runs.
const SHUTDOWN_MESSAGE: &str = "pg-boss shut down while active";

impl WorkerHandle {
    pub(crate) fn spawn<T: Fetched>(
        boss: &PgBoss,
        name: QueueName,
        options: WorkOptions,
        handler: Handler<T>,
    ) -> Self {
        let groups = Arc::new(Mutex::new(LocalGroups::default()));
        let in_flight = InFlight::default();
        let id = WorkerId::random();
        let rate = options.rate_limit.map(|limit| {
            Arc::new(Mutex::new(TokenBucket::new(
                limit,
                Instant::now().into_std(),
            )))
        });
        let circuit = options
            .circuit_breaker
            .map(|breaker| Arc::new(Mutex::new(Circuit::new(breaker))));
        let loops = (0..options.local_concurrency)
            .map(|_| {
                let (stop, stopped) = watch::channel(false);
                let waker = Arc::new(Notify::new());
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
                    own_waker: waker.clone(),
                    rate: rate.clone(),
                    circuit: circuit.clone(),
                };
                WorkerLoop {
                    id: drain_key,
                    stop,
                    task: rt::spawn(worker.run(stopped)),
                    waker,
                }
            })
            .collect();
        Self {
            id,
            name,
            options,
            loops,
            in_flight,
        }
    }

    /// Whether `id` names this `work` call or one of its loops.
    pub(crate) fn answers_to(&self, id: WorkerId) -> bool {
        self.id == id || self.loops.iter().any(|worker| worker.id == id)
    }

    /// Takes out the loops `id` names: every loop when it names the `work` call. Returns them as a
    /// handle of their own, sharing this one's jobs in hand.
    pub(crate) fn split_off(&mut self, id: WorkerId) -> Option<Self> {
        let taken: Vec<WorkerLoop> = if self.id == id {
            std::mem::take(&mut self.loops)
        } else {
            let (taken, kept) = std::mem::take(&mut self.loops)
                .into_iter()
                .partition(|worker| worker.id == id);
            self.loops = kept;
            taken
        };
        (!taken.is_empty()).then(|| Self {
            id: self.id,
            name: self.name.clone(),
            options: self.options.clone(),
            loops: taken,
            in_flight: self.in_flight.clone(),
        })
    }

    /// Whether every loop has been taken out.
    pub(crate) fn is_empty(&self) -> bool {
        self.loops.is_empty()
    }

    /// Whether every loop has been told to stop.
    pub(crate) fn is_stopping(&self) -> bool {
        self.loops.iter().all(|worker| *worker.stop.borrow())
    }

    /// Whether every loop has ended.
    pub(crate) fn is_finished(&self) -> bool {
        self.loops.iter().all(|worker| worker.task.is_finished())
    }

    /// Tells every loop to stop after its current batch, without waiting.
    pub(crate) fn signal_stop(&self) {
        self.loops.iter().for_each(|worker| {
            worker.stop.send_replace(true);
        });
    }

    /// Wakes the loops `id` names, so they fetch now; every loop when it names the `work` call.
    pub(crate) fn wake(&self, id: WorkerId) {
        self.loops
            .iter()
            .filter(|worker| self.id == id || worker.id == id)
            .for_each(|worker| worker.waker.notify_waiters());
    }

    /// Stops the loops and waits for their current batches to settle.
    pub(crate) async fn stop(self, boss: &PgBoss) {
        self.stop_by(boss, None).await;
    }

    /// Stops the loops and waits for their batches until `deadline`; past it, fails the jobs
    /// still held and ends their handlers.
    pub(crate) async fn stop_by(self, boss: &PgBoss, deadline: Option<rt::Instant>) {
        self.signal_stop();
        let mut tasks: Vec<Task<()>> = self.loops.into_iter().map(|worker| worker.task).collect();
        let finished = async {
            for task in &mut tasks {
                if let Err(error) = task.await {
                    tracing::error!(%error, queue = %self.name, "worker task ended abnormally");
                }
            }
        };
        let in_time = match deadline {
            Some(deadline) => rt::timeout_at(deadline, finished).await.is_ok(),
            None => {
                finished.await;
                true
            }
        };
        if in_time {
            return;
        }
        let held: Vec<JobAttempt> = self
            .in_flight
            .locked()
            .iter()
            .map(|(attempt, signal)| {
                signal.cancel(CancelReason::Shutdown);
                *attempt
            })
            .collect();
        if !held.is_empty() {
            let output = error_output(SHUTDOWN_MESSAGE);
            if let Err(error) = boss.fail(self.name.as_str(), held, Some(output)).await {
                tracing::error!(%error, queue = %self.name, "failing jobs held at shutdown failed");
            }
        }
        tasks.iter().for_each(Task::abort);
    }
}

struct Worker<T: Fetched> {
    boss: PgBoss,
    name: QueueName,
    options: WorkOptions,
    handler: Handler<T>,
    groups: Arc<Mutex<LocalGroups>>,
    drain_key: WorkerId,
    in_flight: InFlight,
    own_waker: Arc<Notify>,
    rate: Option<Rate>,
    circuit: Option<Breaker>,
}

/// The token bucket the loops of one `work` call share.
type Rate = Arc<Mutex<TokenBucket>>;

/// The circuit breaker the loops of one `work` call share.
type Breaker = Arc<Mutex<Circuit>>;

impl<T: Fetched> Worker<T> {
    /// What the next fetch may ask for: the batch size, nothing while the circuit is open, a
    /// single probe once it has cooled down, all capped by the rate limit's tokens.
    fn allowance(&self) -> Allowance {
        let now = Instant::now().into_std();
        let granted = self.circuit.as_ref().map_or(
            Allowance::Batch(self.options.batch_size),
            |circuit| circuit.locked().allowance(self.options.batch_size, now),
        );
        let wanted = match granted {
            Allowance::Batch(jobs) => jobs,
            Allowance::Probe => 1,
            Allowance::Wait => return Allowance::Wait,
        };
        let taken = self.rate.as_ref().map_or(wanted, |rate| {
            rate.locked().take(wanted, now)
        });
        if taken == 0 {
            self.hand_back(granted);
            return Allowance::Wait;
        }
        if granted == Allowance::Probe {
            Allowance::Probe
        } else {
            Allowance::Batch(taken)
        }
    }

    /// Gives back the tokens of jobs a fetch asked for but did not get.
    fn return_unused(&self, asked: u32, got: usize) {
        let unused = asked.saturating_sub(u32::try_from(got).unwrap_or(u32::MAX));
        if let Some(rate) = &self.rate {
            rate.locked().give_back(unused);
        }
    }

    /// Gives back a probe this loop was granted but did not use, so another can be granted.
    fn hand_back(&self, allowance: Allowance) {
        if allowance != Allowance::Probe {
            return;
        }
        if let Some(circuit) = &self.circuit {
            circuit.locked().probe_unused(Instant::now().into_std());
        }
    }

    /// How long until the rate limit allows another job and the circuit lets one through.
    fn allowance_wait(&self) -> Duration {
        let now = Instant::now().into_std();
        let rate = self.rate.as_ref().map_or(Duration::ZERO, |rate| {
            rate.locked().until_next(now)
        });
        let circuit = self.circuit.as_ref().map_or(Duration::ZERO, |circuit| {
            circuit.locked().wait(now)
        });
        rate.max(circuit)
    }

    /// Tells the circuit how a batch ended, reporting it when it opens or closes.
    fn record(&self, failure: Failure) {
        let Some(circuit) = &self.circuit else {
            return;
        };
        let change = match failure {
            Failure::Postpone(_) => circuit.locked().unavailable(Instant::now().into_std()),
            Failure::Retry | Failure::Terminal => circuit.locked().recovered(),
        };
        let Some(change) = change else {
            return;
        };
        let queue = self.name.clone();
        let event = match change {
            Change::Opened { cool_down } => {
                tracing::warn!(queue = %queue, ?cool_down, "circuit opened: the queue's service is unavailable");
                Event::CircuitOpened { queue, cool_down }
            }
            Change::Closed => {
                tracing::info!(queue = %queue, "circuit closed: the queue's service is back");
                Event::CircuitClosed { queue }
            }
        };
        self.boss.event_bus().emit(event);
    }

    /// The next fetch: the worker's filter, minus groups at this handle's local limit.
    fn fetch_options(&self, batch_size: u32) -> FetchOptions {
        let mut filter = self.options.filter.clone();
        if let Some(limits) = &self.options.local_group_concurrency {
            let full = self.groups.locked().full(limits);
            filter.ignore_groups.extend(full);
        }
        FetchOptions {
            batch_size,
            ignore_start_after: false,
            filter,
        }
    }

    /// Keeps the jobs within the local group limit and hands the rest back to the queue.
    async fn admit(&self, jobs: Vec<T>) -> Vec<T> {
        let Some(limits) = &self.options.local_group_concurrency else {
            return jobs;
        };
        let (allowed, excess) = self.groups.locked().admit(jobs, limits);
        if !excess.is_empty() {
            let ids: Vec<JobId> = excess.iter().map(|claim| claim.job().id()).collect();
            if let Err(error) = self.boss.restore(self.name.as_str(), &ids).await {
                tracing::error!(%error, queue = %self.name, "handing back jobs over the group limit failed");
            }
        }
        allowed
    }

    /// What this handle's loops hold per group, for the group hop to leave room by.
    fn local_snapshot(&self) -> Option<crate::domain::group_fetch::LocalSnapshot> {
        let limits = self.options.local_group_concurrency.as_ref()?;
        Some(self.groups.locked().snapshot(limits))
    }

    fn release(&self, jobs: &[Job]) {
        if self.options.local_group_concurrency.is_some() {
            self.groups.locked().release(jobs);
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
            let mut notified = std::pin::pin!(notified);
            notified.as_mut().enable();
            let own_notified = self.own_waker.notified();
            let mut own_notified = std::pin::pin!(own_notified);
            own_notified.as_mut().enable();

            let allowance = self.allowance();
            let asked = match allowance {
                Allowance::Batch(jobs) => jobs,
                Allowance::Probe => 1,
                Allowance::Wait => {
                    rt::nap(
                        self.allowance_wait().max(MIN_SLEEP),
                        &mut stopped,
                    )
                    .await;
                    continue;
                }
            };
            let fetch = self
                .boss
                .claim::<T::Row, T>(
                    self.name.as_str(),
                    &self.fetch_options(asked),
                    T::DETAILS,
                    self.local_snapshot(),
                )
                .await;
            events.progress(key, |wip| {
                wip.last_fetched_on = Some(Timestamp::now())
            });
            let got = fetch.as_ref().map_or(0, Vec::len);
            self.return_unused(asked, got);
            if got == 0 {
                self.hand_back(allowance);
            }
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
                            .map(Claimed::job)
                            .filter(|job| job.group_id().is_some())
                            .cloned()
                            .collect();
                        self.process(allowed).await;
                        self.release(&groups);
                    }
                    count
                }
                Err(error) => {
                    self.boss.event_bus().error(EventSource::Worker, &error);
                    0
                }
            };

            if fetched == 0 {
                drains.idle(key, epoch);
            } else if drains.draining() {
                continue;
            }

            let notify_active = self.boss.notify_active(&self.name);
            let ready = self
                .boss
                .cached_queue(&self.name)
                .map_or(0, |queue| queue.counts().ready);
            let remaining = self
                .options
                .next_delay(fetched, notify_active, ready)
                .saturating_sub(started.elapsed());
            if remaining <= MIN_SLEEP || *stopped.borrow() {
                continue;
            }
            let due = if notify_active {
                self.boss
                    .next_deferred_delay(&self.name)
                    .await
                    .unwrap_or_else(|error| {
                        events.error(EventSource::Worker, &error);
                        None
                    })
            } else {
                None
            };
            let wait = due.map_or(remaining, |due| due.min(remaining));
            rt::select! {
                () = rt::sleep(wait) => {}
                () = &mut notified => {}
                () = &mut own_notified => {}
                _ = stopped.changed() => {}
            }
        }
        events.progress(key, |wip| {
            wip.state = WorkerState::Stopping
        });
        drains.leave(key);
        events.leave(key);
    }

    async fn process(&self, mut claims: Vec<T>) {
        let signal = BatchSignal::default();
        claims
            .iter_mut()
            .for_each(|claim| claim.job_mut().signal = signal.job());
        let jobs: Vec<Job> = claims.iter().map(|claim| claim.job().clone()).collect();
        let ids: Vec<JobId> = jobs.iter().map(Job::id).collect();
        let limit = jobs.iter().map(Job::expire_in).max().unwrap_or_default();
        let heartbeat = jobs
            .iter()
            .filter_map(Job::heartbeat)
            .min()
            .map(|interval| {
                self.spawn_heartbeat(
                    &jobs,
                    self.options.heartbeat_refresh.unwrap_or(interval / 2),
                )
            });

        let batch = jobs;
        let attempts = JobRefs::from(&batch);
        self.in_flight.locked().extend(
            batch
                .iter()
                .map(|job| (job.attempt(), job.signal().clone())),
        );
        self.boss.spy_on(&self.name, &ids).await;
        let began = Instant::now();
        self.boss.event_bus().progress(self.drain_key, |wip| {
            wip.count = ids.len();
            wip.last_job_started_on = Some(Timestamp::now());
        });
        let span = self.boss.telemetry().process(self.name.as_str(), &batch);
        let mut running = rt::spawn(span.wrap((self.handler)(claims)));
        let finished = rt::timeout(limit, &mut running).await;
        let failure = match &finished {
            Ok(Ok(Err(error))) => Failure::of(error.as_ref()),
            _ => Failure::Retry,
        };
        self.record(failure);
        let outcome = match finished {
            Ok(Ok(result)) => result.map_err(|error| error_output(&error.to_string())),
            Ok(Err(join_error)) => Err(error_output(&format!(
                "handler panicked: {join_error}"
            ))),
            Err(_) => {
                signal.cancel(CancelReason::Timeout);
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
        let outcome = match (outcome, failure) {
            (Err(output), Failure::Terminal) => Ok(Reply::PerJob(
                ids.iter()
                    .map(|id| JobResult::dead_letter(*id, output.clone()))
                    .collect(),
            )),
            (outcome, _) => outcome,
        };
        let single = ids.len() == 1;
        let settling = async {
            match (outcome, failure) {
                (Ok(Reply::Batch(output)), _) => {
                    let output = single.then_some(output).filter(|value| !value.is_null());
                    (
                        settle_retrying(|| {
                            self.boss.complete(
                                self.name.as_str(),
                                attempts.clone(),
                                output.clone(),
                            )
                        })
                        .await
                        .map(drop),
                        0,
                    )
                }
                (Ok(Reply::Committed), _) => (Ok(()), 0),
                (Ok(Reply::PerJob(results)), _) => {
                    let settlement = Settlement::of(&batch, results);
                    let failures = settlement.failures();
                    (
                        settle_retrying(|| {
                            self.boss.settle_per_job(&self.name, settlement.clone())
                        })
                        .await,
                        failures,
                    )
                }
                (Err(output), Failure::Postpone(delay)) => (
                    settle_retrying(|| {
                        self.boss.postpone(
                            self.name.as_str(),
                            attempts.clone(),
                            output.clone(),
                            delay,
                        )
                    })
                    .await
                    .map(drop),
                    0,
                ),
                (Err(output), _) => (
                    settle_retrying(|| {
                        self.boss.fail(
                            self.name.as_str(),
                            attempts.clone(),
                            output.clone(),
                        )
                    })
                    .await
                    .map(drop),
                    ids.len(),
                ),
            }
        };
        let (settled, failures) = span.wrap(settling).await;
        span.finish(outcome_error.clone());
        if let Err(error) = settled {
            self.boss.event_bus().error(EventSource::Worker, &error);
        }
        {
            let mut held = self.in_flight.locked();
            batch.iter().for_each(|job| {
                held.remove(&job.attempt());
            });
        }
        self.boss.spy_on(&self.name, &ids).await;
        let failure = outcome_error;
        self.boss.event_bus().progress(self.drain_key, |wip| {
            wip.count = 0;
            wip.last_job_ended_on = Some(Timestamp::now());
            wip.last_job_duration = Some(began.elapsed());
            if let Some(message) = failure {
                wip.last_error = Some(message);
                wip.last_error_on = wip.last_job_ended_on;
            }
        });
        self.boss.drains().settled(
            &self.name,
            u64::try_from(ids.len()).unwrap_or(u64::MAX),
            u64::try_from(failures).unwrap_or(u64::MAX),
        );
    }

    /// Reports a handler cancelled for outliving its jobs' expiry; written at most once a minute
    /// per queue, emitted every time.
    async fn warn_overrun(&self, ids: &[JobId], limit: Duration) {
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
        if self.boss.event_bus().warning_due(
            format!("overrun:{}", self.name),
            OVERRUN_WRITE_EVERY,
        ) {
            self.boss
                .raise_warning(
                    WarningType::HandlerOverrun,
                    &message,
                    data,
                )
                .await
        } else {
            self.boss.event_bus().warning(
                &WarningType::HandlerOverrun,
                message,
                data,
            )
        }
    }

    /// Refreshes the batch's heartbeats, fenced to the attempts fetched. A job the refresh did
    /// not reach is no longer active under this worker's claim, so its signal trips; the rest of
    /// the batch runs on.
    fn spawn_heartbeat(&self, jobs: &[Job], every: Duration) -> Task<()> {
        let boss = self.boss.clone();
        let name = self.name.clone();
        let every = every.max(MIN_SLEEP);
        let claims: Vec<(JobAttempt, JobSignal)> = jobs
            .iter()
            .map(|job| (job.attempt(), job.signal().clone()))
            .collect();
        rt::spawn(async move {
            let mut ticks = rt::interval_at(Instant::now() + every, every);
            loop {
                ticks.tick().await;
                let held: Vec<JobAttempt> = claims
                    .iter()
                    .filter(|(_, signal)| !signal.is_cancelled())
                    .map(|(attempt, _)| *attempt)
                    .collect();
                if held.is_empty() {
                    continue;
                }
                match boss.touch(name.as_str(), held).await {
                    Ok(touched) => {
                        let refreshed = touched.settled.unwrap_or_default();
                        claims
                            .iter()
                            .filter(|(attempt, signal)| {
                                !signal.is_cancelled() && !refreshed.contains(&attempt.id)
                            })
                            .for_each(|(_, signal)| signal.cancel(CancelReason::ClaimLost));
                    }
                    // A heartbeat that could not run says nothing about the claims.
                    Err(error) => boss.event_bus().error(EventSource::Worker, &error),
                }
            }
        })
    }
}

/// Runs a settle, again after a short wait when it failed because the connection went away.
async fn settle_retrying<T, F, Fut>(mut settle: F) -> Result<T, Error>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, Error>>,
{
    let mut delays = SETTLE_RETRY_DELAYS.iter();
    loop {
        match settle().await {
            Err(error) if error.is_connection() => match delays.next() {
                Some(delay) => rt::sleep(*delay).await,
                None => return Err(error),
            },
            settled => return settled,
        }
    }
}

fn error_output(message: &str) -> Value {
    json!({ "name": ERROR_NAME, "message": message })
}

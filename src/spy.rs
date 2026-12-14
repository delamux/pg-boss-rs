//! Test spies: a record of what happened to each job of a queue, and a way to wait for it.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use crate::domain::JobId;
use crate::domain::QueueName;
use crate::rt::oneshot;
use serde_json::Value;

/// The points in a job's life a spy records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SpyState {
    /// Sent.
    Created,
    /// Handed to a worker.
    Active,
    /// Its handler succeeded.
    Completed,
    /// Its handler failed with no retry left.
    Failed,
}

/// A job as a spy saw it.
#[derive(Debug, Clone, PartialEq)]
pub struct SpyJob {
    /// The job.
    pub id: JobId,
    /// Its queue.
    pub name: QueueName,
    /// Its data; an object when it was sent without any.
    pub data: Value,
    /// What happened to it.
    pub state: SpyState,
    /// What its handler returned or failed with.
    pub output: Option<Value>,
}

type Selector = Box<dyn Fn(&SpyJob) -> bool + Send>;

struct Waiter {
    state: SpyState,
    selector: Selector,
    reply: oneshot::Sender<SpyJob>,
}

/// Records the jobs of one queue and resolves waits on them.
#[derive(Default)]
pub struct JobSpy {
    seen: Mutex<HashMap<(JobId, SpyState), SpyJob>>,
    waiting: Mutex<Vec<Waiter>>,
}

impl std::fmt::Debug for JobSpy {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("JobSpy").finish_non_exhaustive()
    }
}

impl JobSpy {
    /// Forgets every recorded job and drops every pending wait.
    pub fn clear(&self) {
        if let Ok(mut seen) = self.seen.lock() {
            seen.clear();
        }
        if let Ok(mut waiting) = self.waiting.lock() {
            waiting.clear();
        }
    }

    /// Resolves with the first job in `state` whose data `selector` accepts, already recorded or
    /// yet to come. Resolves with `None` when the spy is cleared first.
    pub async fn wait_for_job(
        &self,
        selector: impl Fn(&Value) -> bool + Send + 'static,
        state: SpyState,
    ) -> Option<SpyJob> {
        self.wait(
            Box::new(move |job| selector(&job.data)),
            state,
        )
        .await
    }

    /// Resolves with job `id` once it reaches `state`.
    pub async fn wait_for_job_with_id(&self, id: JobId, state: SpyState) -> Option<SpyJob> {
        self.wait(Box::new(move |job| job.id == id), state).await
    }

    async fn wait(&self, selector: Selector, state: SpyState) -> Option<SpyJob> {
        let receiver = {
            let seen = self.seen.lock().ok()?;
            if let Some(job) = seen
                .values()
                .find(|job| job.state == state && selector(job))
            {
                return Some(job.clone());
            }
            let (reply, receiver) = oneshot::channel();
            self.waiting.lock().ok()?.push(Waiter {
                state,
                selector,
                reply,
            });
            receiver
        };
        receiver.await.ok()
    }

    /// Records a job and resolves the waits it matches.
    pub(crate) fn record(&self, job: SpyJob) {
        let Ok(mut seen) = self.seen.lock() else {
            return;
        };
        seen.insert((job.id, job.state), job.clone());
        if let Ok(mut waiting) = self.waiting.lock() {
            let (matched, rest): (Vec<Waiter>, Vec<Waiter>) = std::mem::take(&mut *waiting)
                .into_iter()
                .partition(|waiter| waiter.state == job.state && (waiter.selector)(&job));
            *waiting = rest;
            matched
                .into_iter()
                .for_each(|waiter| drop(waiter.reply.send(job.clone())));
        }
    }
}

/// The spies of one client, one per queue, when spies are enabled.
#[derive(Debug, Default)]
pub(crate) struct Spies {
    by_queue: Mutex<HashMap<QueueName, Arc<JobSpy>>>,
}

impl Spies {
    pub(crate) fn get_or_create(&self, name: &QueueName) -> Arc<JobSpy> {
        self.by_queue
            .lock()
            .map(|mut spies| spies.entry(name.clone()).or_default().clone())
            .unwrap_or_default()
    }

    pub(crate) fn get(&self, name: &QueueName) -> Option<Arc<JobSpy>> {
        self.by_queue
            .lock()
            .ok()
            .and_then(|spies| spies.get(name).cloned())
    }

    pub(crate) fn clear(&self) {
        if let Ok(spies) = self.by_queue.lock() {
            spies.values().for_each(|spy| spy.clear());
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn job(id: JobId, state: SpyState, data: Value) -> SpyJob {
        SpyJob {
            id,
            name: QueueName::try_from("q").unwrap(),
            data,
            state,
            output: None,
        }
    }

    #[crate::rt::test]
    async fn a_recorded_job_resolves_a_later_wait() {
        let spy = JobSpy::default();
        let id = JobId::random();
        spy.record(job(
            id,
            SpyState::Created,
            json!({"n": 1}),
        ));
        let found = spy
            .wait_for_job(|data| data["n"] == 1, SpyState::Created)
            .await
            .unwrap();
        assert_eq!(found.id, id);
    }

    #[crate::rt::test]
    async fn a_wait_resolves_when_its_job_arrives_in_its_state() {
        let spy = Arc::new(JobSpy::default());
        let id = JobId::random();
        let waiting = {
            let spy = spy.clone();
            crate::rt::spawn(async move { spy.wait_for_job_with_id(id, SpyState::Completed).await })
        };
        crate::rt::yield_now().await;
        spy.record(job(id, SpyState::Active, json!({})));
        spy.record(job(
            JobId::random(),
            SpyState::Completed,
            json!({}),
        ));
        spy.record(job(id, SpyState::Completed, json!({})));
        assert_eq!(
            waiting.await.unwrap().unwrap().state,
            SpyState::Completed
        );
    }

    #[crate::rt::test]
    async fn clearing_ends_pending_waits() {
        let spy = Arc::new(JobSpy::default());
        let waiting = {
            let spy = spy.clone();
            crate::rt::spawn(async move { spy.wait_for_job(|_| true, SpyState::Failed).await })
        };
        crate::rt::yield_now().await;
        spy.clear();
        assert_eq!(waiting.await.unwrap(), None);
    }
}

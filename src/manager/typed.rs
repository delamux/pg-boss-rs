//! A typed layer over the JSON API: payloads and outputs go through serde.

use std::{future::Future, sync::Arc};

use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

use crate::{
    Error, PgBoss,
    domain::{Job, JobId, JobResult, SendOptions, WorkOptions, WorkerId},
    worker::HandlerError,
};

/// The name the failure output of a job whose payload did not deserialize carries.
const PAYLOAD_ERROR: &str = "PayloadError";

/// A job whose payload was deserialized into `T`.
#[derive(Debug, Clone, PartialEq)]
pub struct TypedJob<T> {
    job: Job,
    data: T,
}

impl<T> TypedJob<T> {
    /// The deserialized payload.
    pub fn data(&self) -> &T {
        &self.data
    }

    /// The job itself: id, retry count, signal and the raw payload.
    pub fn job(&self) -> &Job {
        &self.job
    }

    /// Splits the job from its payload.
    pub fn into_parts(self) -> (Job, T) {
        (self.job, self.data)
    }
}

impl<T> std::ops::Deref for TypedJob<T> {
    type Target = Job;

    fn deref(&self) -> &Job {
        &self.job
    }
}

impl Job {
    /// Deserializes the payload into `T`.
    pub fn data_as<T: DeserializeOwned>(&self) -> Result<T, Error> {
        T::deserialize(self.data()).map_err(Error::Payload)
    }
}

impl PgBoss {
    /// Sends a job whose payload is `data` serialized to JSON. See [`PgBoss::send`].
    pub async fn send_typed<T: Serialize + ?Sized>(
        &self,
        name: &str,
        data: &T,
        options: SendOptions,
    ) -> Result<Option<JobId>, Error> {
        let data = serde_json::to_value(data).map_err(Error::Payload)?;
        self.send(name, data, options).await
    }

    /// Like [`PgBoss::work`], with payloads deserialized into `T` and the handler's output
    /// serialized from `R`.
    ///
    /// A job whose payload does not deserialize never reaches the handler: it fails with a
    /// `PayloadError` output and is retried or dead-lettered by the queue's rules. The rest of
    /// the batch completes when the handler returns `Ok` (a single job stores the output) and
    /// fails when it returns `Err`.
    pub async fn work_typed<T, R, H, Fut>(
        &self,
        name: &str,
        options: WorkOptions,
        handler: H,
    ) -> Result<WorkerId, Error>
    where
        T: DeserializeOwned + Send + 'static,
        R: Serialize + Send + 'static,
        H: Fn(Vec<TypedJob<T>>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R, HandlerError>> + Send + 'static,
    {
        let handler = Arc::new(handler);
        self.work_per_job(name, options, move |jobs| {
            let handler = handler.clone();
            async move {
                let (typed, rejected) = partition(jobs);
                let ids: Vec<JobId> = typed.iter().map(|job| job.id()).collect();
                let single = ids.len() == 1;
                let accepted = match typed.is_empty() {
                    true => Vec::new(),
                    false => match handler(typed).await {
                        Ok(output) => {
                            let output = serde_json::to_value(output)?;
                            let output = single.then_some(output).filter(|value| !value.is_null());
                            ids.into_iter()
                                .map(|id| JobResult::completed(id, output.clone()))
                                .collect()
                        }
                        Err(error) => {
                            let output = json!({"name": "Error", "message": error.to_string()});
                            ids.into_iter()
                                .map(|id| JobResult::failed(id, Some(output.clone())))
                                .collect()
                        }
                    },
                };
                Ok(accepted.into_iter().chain(rejected).collect())
            }
        })
        .await
    }
}

/// Jobs whose payload deserializes, and failures for the rest.
fn partition<T: DeserializeOwned>(jobs: Vec<Job>) -> (Vec<TypedJob<T>>, Vec<JobResult>) {
    jobs.into_iter().fold(
        (Vec::new(), Vec::new()),
        |(mut typed, mut rejected), job| {
            match job.data_as::<T>() {
                Ok(data) => typed.push(TypedJob { job, data }),
                Err(error) => rejected.push(JobResult::failed(
                    job.id(),
                    Some(payload_error(&error)),
                )),
            }
            (typed, rejected)
        },
    )
}

fn payload_error(error: &Error) -> Value {
    json!({"name": PAYLOAD_ERROR, "message": error.to_string()})
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use crate::domain::JobOutcome;

    use super::*;

    #[derive(Debug, Deserialize, PartialEq)]
    struct Email {
        to: String,
    }

    fn job(data: Value) -> Job {
        Job {
            id: JobId::random(),
            name: crate::QueueName::try_from("q").unwrap(),
            data,
            retry_count: 0,
            expire_in: std::time::Duration::from_secs(60),
            heartbeat: None,
            group_id: None,
            group_tier: None,
            trace_context: None,
            signal: Default::default(),
        }
    }

    #[test]
    fn splits_valid_and_invalid_payloads() {
        let good = job(json!({"to": "a@example.com"}));
        let bad = job(json!({"from": 1}));
        let bad_id = bad.id();
        let (typed, rejected) = partition::<Email>(vec![good, bad]);
        assert_eq!(typed.len(), 1);
        assert_eq!(typed[0].data().to, "a@example.com");
        assert_eq!(rejected.len(), 1);
        assert_eq!(rejected[0].id, bad_id);
        assert!(matches!(
            &rejected[0].outcome,
            JobOutcome::Failed(Some(output)) if output["name"] == PAYLOAD_ERROR
        ));
    }

    #[test]
    fn data_as_reports_payload_errors() {
        assert!(matches!(
            job(json!(5)).data_as::<Email>(),
            Err(Error::Payload(_))
        ));
    }
}

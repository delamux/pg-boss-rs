//! A typed layer over the JSON API: payloads and outputs go through serde.

use std::{fmt, future::Future, marker::PhantomData, sync::Arc};

use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

use crate::{
    Error, JobLease, Payload, PgBoss,
    domain::{
        CommandResponse, Failure, FetchOptions, FlowJob, Job, JobId, JobResult, PayloadCodec,
        PayloadFormat, QueueName, SendOptions, WorkOptions, WorkerId,
    },
    work::worker::HandlerError,
};

use super::blocking::run_blocking;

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
    /// The queue `name` bound to the payload type `T`; see [`TypedQueue`]. Checks the name only,
    /// so the queue need not exist yet.
    pub fn queue<T>(&self, name: &str) -> Result<TypedQueue<T>, Error> {
        Ok(TypedQueue {
            boss: self.clone(),
            name: QueueName::try_from(name)?,
            format: PayloadFormat::default(),
            payload: PhantomData,
        })
    }

    /// Sends a job whose payload is `data` serialized to JSON, without binding the queue to a
    /// type. It sends plain JSON, so a typed queue with a codec fails it with a `PayloadError`:
    /// send those through [`TypedQueue::send`]. See [`PgBoss::send`].
    pub async fn send_typed<T: Serialize + ?Sized>(
        &self,
        name: &str,
        data: &T,
    ) -> Result<Option<JobId>, Error> {
        self.send_typed_with(name, data, SendOptions::default())
            .await
    }

    /// Like [`PgBoss::send_typed`], with options. See [`PgBoss::send_with`].
    pub async fn send_typed_with<T: Serialize + ?Sized>(
        &self,
        name: &str,
        data: &T,
        options: SendOptions,
    ) -> Result<Option<JobId>, Error> {
        let data = serde_json::to_value(data).map_err(Error::Payload)?;
        self.send_with(name, data, options).await
    }
}

/// A queue bound to its payload type, from [`PgBoss::queue`]: sending anything but a `T` does
/// not compile, and fetched or worked jobs arrive with their payload deserialized into `T`.
///
/// ```no_run
/// # async fn example(boss: pg_boss::PgBoss) -> Result<(), pg_boss::Error> {
/// #[derive(serde::Serialize, serde::Deserialize)]
/// struct Email { to: String }
///
/// let emails = boss.queue::<Email>("emails")?;
/// emails.send(&Email { to: "ana@example.com".into() }).await?;
/// # Ok(()) }
/// ```
///
/// ```compile_fail
/// # async fn example(boss: pg_boss::PgBoss) -> Result<(), pg_boss::Error> {
/// # #[derive(serde::Serialize, serde::Deserialize)]
/// # struct Email { to: String }
/// #[derive(serde::Serialize)]
/// struct Sms { to: String }
///
/// let emails = boss.queue::<Email>("emails")?;
/// emails.send(&Sms { to: "+34600000000".into() }).await?;
/// # Ok(()) }
/// ```
pub struct TypedQueue<T> {
    boss: PgBoss,
    name: QueueName,
    format: PayloadFormat,
    payload: PhantomData<fn() -> T>,
}

impl<T> TypedQueue<T> {
    /// The queue's name.
    pub fn name(&self) -> &QueueName {
        &self.name
    }

    /// The same queue with its payloads stored through `codec`, compressed or encrypted, as an
    /// envelope naming the codec. Its fetch, lease and work read them back through it and fail a
    /// job whose payload it cannot decode, as they fail one that does not deserialize. Every
    /// sender and worker of the queue needs the same codec; the default stores plain JSON.
    pub fn with_codec(self, codec: impl PayloadCodec + 'static) -> Self {
        Self {
            format: PayloadFormat::encoded(codec),
            ..self
        }
    }
}

impl<T: Serialize> TypedQueue<T> {
    /// A [`FlowJob`] for this queue carrying `data`, known inside the flow as `reference`.
    pub fn flow_job(&self, reference: impl Into<String>, data: &T) -> Result<FlowJob, Error> {
        let data = self.format.encode(data)?;
        Ok(FlowJob::new(reference, self.name.as_str()).data(data))
    }

    /// Sends a job carrying `data`, with the queue's defaults. See [`PgBoss::send`].
    pub async fn send(&self, data: &T) -> Result<Option<JobId>, Error> {
        self.send_with(data, SendOptions::default()).await
    }

    /// Sends a job carrying `data`, with options. See [`PgBoss::send_with`].
    pub async fn send_with(&self, data: &T, options: SendOptions) -> Result<Option<JobId>, Error> {
        let data = self.format.encode(data)?;
        self.boss.send_with(self.name.as_str(), data, options).await
    }
}

impl<T: DeserializeOwned + Send + 'static> TypedQueue<T> {
    /// Fetches jobs like [`PgBoss::fetch`]. A fetched job whose payload does not deserialize into
    /// `T` is failed with a `PayloadError` output and left out, as a typed worker does.
    pub async fn fetch(&self, options: FetchOptions) -> Result<Vec<TypedJob<T>>, Error> {
        let jobs = self.boss.fetch(self.name.as_str(), options).await?;
        let (typed, rejected) = partition(jobs, &self.format);
        for (id, output) in rejected {
            self.boss.fail(self.name.as_str(), id, Some(output)).await?;
        }
        Ok(typed)
    }

    /// Leases jobs like [`PgBoss::lease`]. A leased job whose payload does not deserialize into
    /// `T` is failed with a `PayloadError` output and left out, as [`TypedQueue::fetch`] does.
    pub async fn lease(&self, options: FetchOptions) -> Result<Vec<TypedLease<T>>, Error> {
        let leases = self.boss.lease(self.name.as_str(), options).await?;
        let mut typed = Vec::with_capacity(leases.len());
        for lease in leases {
            match self.format.decode::<T>(lease.job().data()) {
                Ok(data) => typed.push(TypedLease { lease, data }),
                Err(error) => {
                    lease.fail(payload_error(&error)).await?;
                }
            }
        }
        Ok(typed)
    }

    /// Works the queue with a synchronous handler on the blocking pool, like
    /// [`PgBoss::work_blocking`], its jobs deserialized as in [`TypedQueue::work`].
    pub async fn work_blocking<R, H>(
        &self,
        options: WorkOptions,
        handler: H,
    ) -> Result<WorkerId, Error>
    where
        R: Serialize + Send + 'static,
        H: Fn(Vec<TypedJob<T>>) -> Result<R, HandlerError> + Send + Sync + 'static,
    {
        let handler = Arc::new(handler);
        self.work(options, move |jobs| {
            run_blocking(handler.clone(), jobs)
        })
        .await
    }

    /// Like [`PgBoss::work`], with payloads deserialized into `T` and the handler's output
    /// serialized from `R`.
    ///
    /// A job whose payload does not deserialize never reaches the handler: it fails with a
    /// `PayloadError` output and is retried or dead-lettered by the queue's rules. The rest of
    /// the batch completes when the handler returns `Ok` (a single job stores the output) and
    /// fails when it returns `Err`.
    ///
    /// ```no_run
    /// # async fn example(boss: pg_boss::PgBoss) -> Result<(), pg_boss::Error> {
    /// use pg_boss::{HandlerError, WorkOptions};
    ///
    /// #[derive(serde::Serialize, serde::Deserialize)]
    /// struct Email { to: String }
    ///
    /// let emails = boss.queue::<Email>("emails")?;
    /// emails
    ///     .work(WorkOptions::default(), |jobs| async move {
    ///         for job in &jobs {
    ///             println!("sending to {}", job.data().to); // a &Email, no JSON indexing
    ///         }
    ///         Ok::<_, HandlerError>(())
    ///     })
    ///     .await?;
    /// # Ok(()) }
    /// ```
    pub async fn work<R, H, Fut>(&self, options: WorkOptions, handler: H) -> Result<WorkerId, Error>
    where
        R: Serialize + Send + 'static,
        H: Fn(Vec<TypedJob<T>>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R, HandlerError>> + Send + 'static,
    {
        let handler = Arc::new(handler);
        let format = self.format.clone();
        self.boss
            .work_per_job(
                self.name.as_str(),
                options,
                move |jobs| {
                    let handler = handler.clone();
                    let format = format.clone();
                    async move {
                        let (typed, rejected) = partition(jobs, &format);
                        let ids: Vec<JobId> = typed.iter().map(|job| job.id()).collect();
                        let single = ids.len() == 1;
                        let accepted = if typed.is_empty() {
                            Vec::new()
                        } else {
                            match handler(typed).await {
                                Ok(output) => {
                                    let output = serde_json::to_value(output)?;
                                    let output =
                                        single.then_some(output).filter(|value| !value.is_null());
                                    ids.into_iter()
                                        .map(|id| JobResult::completed(id, output.clone()))
                                        .collect()
                                }
                                Err(error) => {
                                    let failure = Failure::of(error.as_ref());
                                    let output =
                                        json!({"name": "Error", "message": error.to_string()});
                                    ids.into_iter()
                                        .map(|id| failure.result(id, output.clone()))
                                        .collect()
                                }
                            }
                        };
                        let rejected = rejected
                            .into_iter()
                            .map(|(id, output)| JobResult::failed(id, Some(output)));
                        Ok(accepted.into_iter().chain(rejected).collect())
                    }
                },
            )
            .await
    }
}

/// A [`JobLease`] whose payload was deserialized into `T`: dropped unsettled, it fails its job
/// at once.
#[derive(Debug)]
#[must_use = "a lease dropped unsettled fails its job"]
pub struct TypedLease<T> {
    lease: JobLease,
    data: T,
}

impl<T> TypedLease<T> {
    /// The deserialized payload.
    pub fn data(&self) -> &T {
        &self.data
    }

    /// The leased job: id, retry count, signal and the raw payload.
    pub fn job(&self) -> &Job {
        self.lease.job()
    }

    /// Completes the job like [`JobLease::complete`].
    pub async fn complete(
        self,
        output: impl Into<Option<Payload>>,
    ) -> Result<CommandResponse, Error> {
        self.lease.complete(output).await
    }

    /// Fails the job like [`JobLease::fail`].
    pub async fn fail(self, output: impl Into<Option<Payload>>) -> Result<CommandResponse, Error> {
        self.lease.fail(output).await
    }

    /// Puts the job back in its queue without spending a retry, like [`JobLease::release`].
    pub async fn release(self) -> Result<CommandResponse, Error> {
        self.lease.release().await
    }

    /// Ends the lease without settling the job, like [`JobLease::into_job`].
    pub fn into_job(self) -> TypedJob<T> {
        TypedJob {
            job: self.lease.into_job(),
            data: self.data,
        }
    }
}

impl<T> Clone for TypedQueue<T> {
    fn clone(&self) -> Self {
        Self {
            boss: self.boss.clone(),
            name: self.name.clone(),
            format: self.format.clone(),
            payload: PhantomData,
        }
    }
}

impl<T> fmt::Debug for TypedQueue<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TypedQueue")
            .field("name", &self.name)
            .field("payload", &std::any::type_name::<T>())
            .field("format", &self.format)
            .finish()
    }
}

/// Jobs whose payload deserializes, and the failure output for each of the rest.
fn partition<T: DeserializeOwned>(
    jobs: Vec<Job>,
    format: &PayloadFormat,
) -> (Vec<TypedJob<T>>, Vec<(JobId, Value)>) {
    jobs.into_iter().fold(
        (Vec::new(), Vec::new()),
        |(mut typed, mut rejected), job| {
            match format.decode::<T>(job.data()) {
                Ok(data) => typed.push(TypedJob { job, data }),
                Err(error) => rejected.push((job.id(), payload_error(&error))),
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
        let (typed, rejected) = partition::<Email>(
            vec![good, bad],
            &PayloadFormat::default(),
        );
        assert_eq!(typed.len(), 1);
        assert_eq!(typed[0].data().to, "a@example.com");
        assert_eq!(rejected.len(), 1);
        assert_eq!(rejected[0].0, bad_id);
        assert_eq!(rejected[0].1["name"], PAYLOAD_ERROR);
    }

    #[test]
    fn data_as_reports_payload_errors() {
        assert!(matches!(
            job(json!(5)).data_as::<Email>(),
            Err(Error::Payload(_))
        ));
    }
}

use std::collections::BTreeMap;

use serde_json::{Value, json};

use crate::{
    Error, PgBoss,
    adapters::sql::PgConnection,
    db::{Db, Statement},
    domain::{DependencyOutput, DependencyRef, Flow, FlowJob, JobId, QueueName},
    maintenance::claim_timer::Anchor,
    plans::{
        flow::{self as plan, FLOW_BATCH_SIZE, MAX_BATCHES_PER_PASS},
        jobs::{insert_jobs, job_payload},
        supervise::QUEUE_CHUNK,
    },
    telemetry::{Attempted, Operation, conventions::attach_carrier},
};

impl PgBoss {
    /// Sends a set of jobs where some wait for others: a job starts only once every job it
    /// depends on has completed. Returns each job's id by its reference.
    pub async fn flow(&self, jobs: Vec<FlowJob>) -> Result<BTreeMap<String, JobId>, Error> {
        self.flow_with(jobs, None).await
    }

    /// Inserts the flow in a transaction of its own when `connection` is `None`; otherwise its
    /// statements join the caller's transaction.
    pub(crate) async fn flow_with(
        &self,
        jobs: Vec<FlowJob>,
        connection: Option<&mut PgConnection>,
    ) -> Result<BTreeMap<String, JobId>, Error> {
        let flow = Flow::try_from(jobs)?;
        let queues: std::collections::BTreeSet<&QueueName> =
            flow.jobs.iter().map(|job| &job.name).collect();
        let destination = match queues.into_iter().collect::<Vec<_>>().as_slice() {
            [only] => Some(only.as_str().to_string()),
            _ => None,
        };
        let count = flow.jobs.len();
        self.telemetry()
            .send(
                Operation::Flow,
                destination.as_deref(),
                Attempted::Jobs(count),
                |ids: &BTreeMap<String, JobId>| ids.values().copied().collect(),
                |carrier| self.insert_flow(flow, carrier, connection),
            )
            .await
    }

    async fn insert_flow(
        &self,
        flow: Flow,
        carrier: Option<Value>,
        connection: Option<&mut PgConnection>,
    ) -> Result<BTreeMap<String, JobId>, Error> {
        let mut by_queue: BTreeMap<&QueueName, Vec<Value>> = BTreeMap::new();
        for job in &flow.jobs {
            let pending = job.parents.len();
            let mut payload = job_payload(job.data.as_ref(), &job.options, None);
            if let Value::Object(map) = &mut payload {
                map.insert("id".into(), json!(job.id));
                if pending > 0 {
                    map.insert("blocked".into(), json!(true));
                    map.insert(
                        "pendingDependencies".into(),
                        json!(pending),
                    );
                }
                if job.blocking {
                    map.insert("blocking".into(), json!(true));
                }
            }
            by_queue.entry(&job.name).or_default().push(payload);
        }
        let dependencies: Vec<Value> = flow
            .jobs
            .iter()
            .flat_map(|job| {
                job.parents.iter().map(move |(parent_name, parent_id)| {
                    json!({
                        "child_name": job.name.as_str(),
                        "child_id": job.id,
                        "parent_name": parent_name.as_str(),
                        "parent_id": parent_id,
                    })
                })
            })
            .collect();

        let mut queues = Vec::new();
        for name in by_queue.keys() {
            queues.push(self.queue_cache(name).await?);
        }
        match connection {
            Some(connection) => {
                self.insert_flow_rows(
                    connection,
                    &queues,
                    &by_queue,
                    dependencies,
                    carrier.as_ref(),
                )
                .await?;
            }
            None => {
                self.db()
                    .in_transaction(async |transaction| {
                        self.insert_flow_rows(
                            transaction,
                            &queues,
                            &by_queue,
                            dependencies,
                            carrier.as_ref(),
                        )
                        .await
                    })
                    .await?;
                queues
                    .iter()
                    .for_each(|queue| self.wake_workers(queue.name()));
            }
        }
        Ok(flow
            .jobs
            .into_iter()
            .map(|job| (job.reference, job.id))
            .collect())
    }

    /// The flow's jobs, queue by queue, then its dependency edges, on one connection.
    async fn insert_flow_rows(
        &self,
        connection: &mut PgConnection,
        queues: &[crate::domain::Queue],
        by_queue: &BTreeMap<&QueueName, Vec<Value>>,
        dependencies: Vec<Value>,
        carrier: Option<&Value>,
    ) -> Result<(), Error> {
        for queue in queues {
            let mut payload = Value::Array(by_queue.get(queue.name()).cloned().unwrap_or_default());
            attach_carrier(&mut payload, carrier);
            Statement::new(insert_jobs(
                self.schema(),
                queue.table(),
                queue.name(),
                queue.notify(),
            ))
            .bind(payload.to_string())
            .execute(&mut *connection)
            .await?;
        }
        Statement::new(plan::insert_dependencies(self.schema()))
            .bind(Value::Array(dependencies).to_string())
            .execute(connection)
            .await
            .map(drop)
    }

    /// The jobs a job waits for, ordered by queue then id.
    pub async fn get_dependencies(
        &self,
        name: &str,
        id: JobId,
        after: Option<&DependencyRef>,
        limit: Option<u32>,
    ) -> Result<Vec<DependencyRef>, Error> {
        self.dependency_refs(
            &mut self.pool(),
            plan::get_dependencies(self.schema()),
            name,
            id,
            after,
            limit,
        )
        .await
    }

    /// The jobs a job waits for, with the output each completed with, ordered by queue then id:
    /// at most `limit` (1000 by default), after `after`. Jobs already deleted are left out.
    pub async fn dependency_outputs(
        &self,
        name: &str,
        id: JobId,
        after: Option<&DependencyRef>,
        limit: Option<u32>,
    ) -> Result<Vec<DependencyOutput>, Error> {
        let name = QueueName::try_from(name)?;
        let rows: Vec<(String, JobId, Option<Value>)> = Statement::new(
            plan::get_dependency_outputs(self.schema()),
        )
        .bind(name.as_str())
        .bind(id)
        .bind(after.map(|reference| reference.name.as_str()))
        .bind(after.map(|reference| reference.id))
        .bind(i64::from(limit.unwrap_or(1000)))
        .fetch_all(&mut self.pool())
        .await?;
        rows.into_iter()
            .map(|(name, id, output)| {
                QueueName::try_from(name).map(|name| DependencyOutput {
                    dependency: DependencyRef { name, id },
                    output,
                })
            })
            .collect()
    }

    /// The jobs that wait for a job, ordered by queue then id.
    pub async fn get_dependents(
        &self,
        name: &str,
        id: JobId,
        after: Option<&DependencyRef>,
        limit: Option<u32>,
    ) -> Result<Vec<DependencyRef>, Error> {
        self.dependency_refs(
            &mut self.pool(),
            plan::get_dependents(self.schema()),
            name,
            id,
            after,
            limit,
        )
        .await
    }

    /// Starts the flow jobs whose dependencies have all completed. The background resolver does
    /// the same on its interval. Returns how many completed parents it processed.
    pub async fn resolve_flow(&self) -> Result<u64, Error> {
        let _running = self.activity().enter(crate::activity::Pass::Flow);
        let mut by_table: BTreeMap<String, Vec<QueueName>> = BTreeMap::new();
        for queue in self.get_queues().await? {
            by_table
                .entry(queue.table().to_string())
                .or_default()
                .push(queue.name().clone());
        }
        let mut total = 0;
        for (table, names) in by_table {
            for chunk in names.chunks(QUEUE_CHUNK) {
                let bound: Vec<String> = chunk.iter().map(ToString::to_string).collect();
                for _ in 0..MAX_BATCHES_PER_PASS {
                    let resolved: i32 = Statement::new(plan::resolve_flow_jobs(
                        self.schema(),
                        &table,
                    ))
                    .bind(&bound)
                    .fetch_scalar(&mut self.pool())
                    .await?;
                    let count = u64::try_from(resolved).unwrap_or_default();
                    total += count;
                    if count > 0 {
                        self.event_bus().emit(crate::events::Event::Flow {
                            table: table.clone(),
                            resolved: count,
                        });
                    }
                    if resolved < FLOW_BATCH_SIZE {
                        break;
                    }
                }
                chunk.iter().for_each(|name| self.wake_workers(name));
            }
        }
        Ok(total)
    }

    /// Claims the flow pass for its interval, then resolves; does nothing if another client did.
    /// Returns how many parents it resolved and when the claim returned, which anchors the next
    /// attempt.
    pub(crate) async fn resolve_flow_anchored(&self) -> Result<(u64, Anchor), Error> {
        let interval = self.settings().flow_interval;
        let claimed: Option<i32> = Statement::new(plan::claim_flow(self.schema()))
            .bind(interval.as_secs_f64())
            .fetch_optional_scalar(&mut self.pool())
            .await?;
        let anchor = Anchor::now(interval);
        match claimed {
            Some(_) => self.resolve_flow().await.map(|resolved| (resolved, anchor)),
            None => Ok((0, anchor)),
        }
    }

    pub(crate) async fn dependency_refs(
        &self,
        db: &mut impl Db,
        sql: String,
        name: &str,
        id: JobId,
        after: Option<&DependencyRef>,
        limit: Option<u32>,
    ) -> Result<Vec<DependencyRef>, Error> {
        let name = QueueName::try_from(name)?;
        let rows: Vec<(String, JobId)> = Statement::new(sql)
            .bind(name.as_str())
            .bind(id)
            .bind(after.map(|reference| reference.name.as_str()))
            .bind(after.map(|reference| reference.id))
            .bind(i64::from(limit.unwrap_or(1000)))
            .fetch_all(db)
            .await?;
        rows.into_iter()
            .map(|(name, id)| QueueName::try_from(name).map(|name| DependencyRef { name, id }))
            .collect()
    }
}

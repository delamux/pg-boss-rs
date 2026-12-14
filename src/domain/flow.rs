use std::collections::{HashMap, HashSet, VecDeque};

use serde_json::Value;
use uuid::Uuid;

use super::{QueueName, SendOptions};
use crate::Error;

/// One job of a flow: a reference other jobs of the flow can depend on, and the jobs it waits for.
#[derive(Debug, Clone)]
pub struct FlowJob {
    pub(crate) reference: String,
    pub(crate) name: String,
    pub(crate) data: Option<Value>,
    pub(crate) options: SendOptions,
    pub(crate) depends_on: Vec<String>,
}

impl FlowJob {
    /// A job for queue `name`, known inside the flow as `reference`.
    pub fn new(reference: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            reference: reference.into(),
            name: name.into(),
            data: None,
            options: SendOptions::default(),
            depends_on: Vec::new(),
        }
    }

    /// Payload of the job.
    pub fn data(mut self, data: Value) -> Self {
        self.data = Some(data);
        self
    }

    /// Send options of the job.
    pub fn options(mut self, options: SendOptions) -> Self {
        self.options = options;
        self
    }

    /// Jobs of the flow, by reference, that must complete before this one starts.
    pub fn depends_on<I, S>(mut self, references: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.depends_on = references.into_iter().map(Into::into).collect();
        self
    }
}

/// A validated flow, each job with the id it will be sent with.
#[derive(Debug, Clone)]
pub(crate) struct Flow {
    pub(crate) jobs: Vec<PlannedJob>,
}

/// A flow job ready to send.
#[derive(Debug, Clone)]
pub(crate) struct PlannedJob {
    pub(crate) reference: String,
    pub(crate) id: Uuid,
    pub(crate) name: QueueName,
    pub(crate) data: Option<Value>,
    pub(crate) options: SendOptions,
    pub(crate) parents: Vec<(QueueName, Uuid)>,
    pub(crate) blocking: bool,
}

impl TryFrom<Vec<FlowJob>> for Flow {
    type Error = Error;

    fn try_from(jobs: Vec<FlowJob>) -> Result<Self, Self::Error> {
        let invalid = |rule: String| Error::InvalidFlow(rule);
        if jobs.len() < 2 {
            return Err(invalid(
                "a flow needs at least 2 jobs".into(),
            ));
        }
        let mut references = HashSet::new();
        for job in &jobs {
            if job.reference.is_empty() {
                return Err(invalid(
                    "every job needs a non-empty reference".into(),
                ));
            }
            if !references.insert(job.reference.as_str()) {
                return Err(invalid(format!(
                    "duplicate reference {:?}",
                    job.reference
                )));
            }
        }
        if jobs.iter().all(|job| job.depends_on.is_empty()) {
            return Err(invalid(
                "at least one job must depend on another".into(),
            ));
        }
        for job in &jobs {
            for parent in &job.depends_on {
                if parent == &job.reference {
                    return Err(invalid(format!(
                        "job {:?} cannot depend on itself",
                        job.reference
                    )));
                }
                if !references.contains(parent.as_str()) {
                    return Err(invalid(format!(
                        "dependency {parent:?} is not in the flow"
                    )));
                }
            }
        }
        if has_cycle(&jobs) {
            return Err(invalid(
                "dependencies form a cycle".into(),
            ));
        }

        let ids: HashMap<&str, Uuid> = jobs
            .iter()
            .map(|job| {
                (
                    job.reference.as_str(),
                    job.options.id.unwrap_or_else(Uuid::new_v4),
                )
            })
            .collect();
        let names: HashMap<&str, QueueName> = jobs
            .iter()
            .map(|job| {
                QueueName::try_from(job.name.as_str()).map(|name| (job.reference.as_str(), name))
            })
            .collect::<Result<_, _>>()?;
        let parents: HashSet<&str> = jobs
            .iter()
            .flat_map(|job| job.depends_on.iter().map(String::as_str))
            .collect();

        let planned = jobs
            .iter()
            .map(|job| {
                let unique: Vec<&str> = job
                    .depends_on
                    .iter()
                    .map(String::as_str)
                    .collect::<HashSet<_>>()
                    .into_iter()
                    .collect();
                PlannedJob {
                    reference: job.reference.clone(),
                    id: ids[job.reference.as_str()],
                    name: names[job.reference.as_str()].clone(),
                    data: job.data.clone(),
                    options: job.options.clone(),
                    parents: unique
                        .iter()
                        .map(|parent| (names[parent].clone(), ids[parent]))
                        .collect(),
                    blocking: parents.contains(job.reference.as_str()),
                }
            })
            .collect();
        Ok(Flow { jobs: planned })
    }
}

/// Kahn's algorithm: a flow has a cycle when some job never reaches zero pending parents.
fn has_cycle(jobs: &[FlowJob]) -> bool {
    let mut pending: HashMap<&str, usize> =
        jobs.iter().map(|job| (job.reference.as_str(), 0)).collect();
    let mut children: HashMap<&str, Vec<&str>> = HashMap::new();
    for job in jobs {
        for parent in &job.depends_on {
            children
                .entry(parent.as_str())
                .or_default()
                .push(job.reference.as_str());
            *pending.entry(job.reference.as_str()).or_default() += 1;
        }
    }
    let mut ready: VecDeque<&str> = pending
        .iter()
        .filter(|(_, count)| **count == 0)
        .map(|(reference, _)| *reference)
        .collect();
    let mut visited = 0;
    while let Some(current) = ready.pop_front() {
        visited += 1;
        for child in children.get(current).into_iter().flatten() {
            if let Some(count) = pending.get_mut(child) {
                *count -= 1;
                if *count == 0 {
                    ready.push_back(child);
                }
            }
        }
    }
    visited < jobs.len()
}

/// A job on one side of a dependency.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DependencyRef {
    /// Queue of the job.
    pub name: QueueName,
    /// Id of the job.
    pub id: Uuid,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rule(jobs: Vec<FlowJob>) -> String {
        match Flow::try_from(jobs) {
            Err(Error::InvalidFlow(rule)) => rule,
            other => panic!("expected an invalid flow, got {other:?}"),
        }
    }

    #[test]
    fn plans_ids_parents_and_blocking() {
        let flow = Flow::try_from(vec![
            FlowJob::new("fetch", "a"),
            FlowJob::new("render", "b").depends_on(["fetch", "fetch"]),
        ])
        .unwrap();
        let fetch = &flow.jobs[0];
        let render = &flow.jobs[1];
        assert!(fetch.blocking);
        assert!(!render.blocking);
        assert_eq!(
            render.parents,
            vec![(fetch.name.clone(), fetch.id)]
        );
    }

    #[test]
    fn rejects_flows_upstream_rejects() {
        assert!(rule(vec![FlowJob::new("a", "q")]).contains("at least 2"));
        assert!(
            rule(vec![
                FlowJob::new("a", "q"),
                FlowJob::new("a", "q")
            ])
            .contains("duplicate")
        );
        assert!(
            rule(vec![
                FlowJob::new("a", "q"),
                FlowJob::new("b", "q")
            ])
            .contains("depend")
        );
        assert!(
            rule(vec![
                FlowJob::new("a", "q").depends_on(["x"]),
                FlowJob::new("b", "q")
            ])
            .contains("not in the flow")
        );
        assert!(
            rule(vec![
                FlowJob::new("a", "q").depends_on(["a"]),
                FlowJob::new("b", "q")
            ])
            .contains("itself")
        );
        let cycle = vec![
            FlowJob::new("a", "q").depends_on(["b"]),
            FlowJob::new("b", "q").depends_on(["a"]),
        ];
        assert!(rule(cycle).contains("cycle"));
    }
}

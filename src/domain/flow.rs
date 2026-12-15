use std::collections::{HashMap, HashSet, VecDeque};

use serde::de::DeserializeOwned;
use serde_json::Value;

use super::{JobId, QueueName, SendOptions};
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
    pub(crate) id: JobId,
    pub(crate) name: QueueName,
    pub(crate) data: Option<Value>,
    pub(crate) options: SendOptions,
    pub(crate) parents: Vec<(QueueName, JobId)>,
    pub(crate) blocking: bool,
}

impl TryFrom<Vec<FlowJob>> for Flow {
    type Error = Error;

    fn try_from(jobs: Vec<FlowJob>) -> Result<Self, Self::Error> {
        if jobs.len() < 2 {
            return Err(invalid("a flow needs at least 2 jobs"));
        }
        let references = unique_references(&jobs)?;
        if jobs.iter().all(|job| job.depends_on.is_empty()) {
            return Err(invalid(
                "at least one job must depend on another",
            ));
        }
        jobs.iter()
            .try_for_each(|job| check_parents(job, &references))?;
        if has_cycle(&jobs) {
            return Err(invalid("dependencies form a cycle"));
        }
        let targets = targets(&jobs)?;
        let blocking: HashSet<&str> = jobs
            .iter()
            .flat_map(|job| job.depends_on.iter().map(String::as_str))
            .collect();
        let planned = jobs
            .iter()
            .map(|job| plan(job, &targets, &blocking))
            .collect::<Result<_, _>>()?;
        Ok(Flow { jobs: planned })
    }
}

type Targets<'a> = HashMap<&'a str, (QueueName, JobId)>;

fn invalid(rule: impl Into<String>) -> Error {
    Error::InvalidFlow(rule.into())
}

fn unique_references(jobs: &[FlowJob]) -> Result<HashSet<&str>, Error> {
    let mut references = HashSet::new();
    jobs.iter().try_for_each(|job| {
        if job.reference.is_empty() {
            return Err(invalid(
                "every job needs a non-empty reference",
            ));
        }
        match references.insert(job.reference.as_str()) {
            true => Ok(()),
            false => Err(invalid(format!(
                "duplicate reference {:?}",
                job.reference
            ))),
        }
    })?;
    Ok(references)
}

fn check_parents(job: &FlowJob, references: &HashSet<&str>) -> Result<(), Error> {
    job.depends_on.iter().try_for_each(|parent| {
        if parent == &job.reference {
            return Err(invalid(format!(
                "job {:?} cannot depend on itself",
                job.reference
            )));
        }
        match references.contains(parent.as_str()) {
            true => Ok(()),
            false => Err(invalid(format!(
                "dependency {parent:?} is not in the flow"
            ))),
        }
    })
}

fn targets(jobs: &[FlowJob]) -> Result<Targets<'_>, Error> {
    jobs.iter()
        .map(|job| {
            let name = QueueName::try_from(job.name.as_str())?;
            let id = job.options.id.unwrap_or_else(JobId::random);
            Ok((job.reference.as_str(), (name, id)))
        })
        .collect()
}

fn target<'a>(targets: &'a Targets<'_>, reference: &str) -> Result<&'a (QueueName, JobId), Error> {
    targets.get(reference).ok_or_else(|| {
        invalid(format!(
            "dependency {reference:?} is not in the flow"
        ))
    })
}

fn plan(
    job: &FlowJob,
    targets: &Targets<'_>,
    blocking: &HashSet<&str>,
) -> Result<PlannedJob, Error> {
    let (name, id) = target(targets, &job.reference)?;
    let mut seen = HashSet::new();
    let parents = job
        .depends_on
        .iter()
        .filter(|parent| seen.insert(parent.as_str()))
        .map(|parent| target(targets, parent).cloned())
        .collect::<Result<_, _>>()?;
    Ok(PlannedJob {
        reference: job.reference.clone(),
        id: *id,
        name: name.clone(),
        data: job.data.clone(),
        options: job.options.clone(),
        parents,
        blocking: blocking.contains(job.reference.as_str()),
    })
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
    pub id: JobId,
}

/// A job another job waits for, with the output it completed with.
#[derive(Debug, Clone, PartialEq)]
pub struct DependencyOutput {
    pub(crate) dependency: DependencyRef,
    pub(crate) output: Option<Value>,
}

impl DependencyOutput {
    /// Queue of the job waited for.
    pub fn name(&self) -> &QueueName {
        &self.dependency.name
    }

    /// Id of the job waited for.
    pub fn id(&self) -> JobId {
        self.dependency.id
    }

    /// The job waited for, as a reference to page after.
    pub fn dependency(&self) -> DependencyRef {
        self.dependency.clone()
    }

    /// The output the job stored, if any.
    pub fn output(&self) -> Option<&Value> {
        self.output.as_ref()
    }

    /// Deserializes the output into `T`; a job without output reads as `null`.
    pub fn output_as<T: DeserializeOwned>(&self) -> Result<T, Error> {
        T::deserialize(self.output.as_ref().unwrap_or(&Value::Null)).map_err(Error::Payload)
    }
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

    fn dependency_output(output: Option<Value>) -> DependencyOutput {
        DependencyOutput {
            dependency: DependencyRef {
                name: QueueName::try_from("charge").unwrap(),
                id: JobId::random(),
            },
            output,
        }
    }

    #[test]
    fn a_dependency_without_output_reads_as_null() {
        let output = dependency_output(None);
        assert_eq!(
            output.output_as::<Option<u32>>().unwrap(),
            None
        );
        assert!(matches!(
            output.output_as::<u32>(),
            Err(Error::Payload(_))
        ));
        assert_eq!(
            dependency_output(Some(Value::from(3)))
                .output_as::<u32>()
                .unwrap(),
            3
        );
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
    fn parents_keep_the_order_they_were_declared_in_without_repeats() {
        let references = ["e", "d", "c", "b", "a"];
        let flow = Flow::try_from(
            references
                .iter()
                .map(|reference| FlowJob::new(*reference, *reference))
                .chain([FlowJob::new("last", "q").depends_on(["e", "d", "c", "e", "b", "a"])])
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let ids: Vec<JobId> = flow.jobs[..5].iter().map(|job| job.id).collect();
        let parents: Vec<JobId> = flow.jobs[5].parents.iter().map(|(_, id)| *id).collect();
        assert_eq!(parents, ids);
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

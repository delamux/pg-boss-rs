use super::{Job, JobId};

/// A job as one fetch claimed it: its id and the retry count it was fetched at.
///
/// A command given attempts instead of plain ids only touches a job while it is still active under
/// that attempt. Once the job has been retried, or its claim has otherwise lapsed, the command
/// leaves it alone and reports it as not affected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct JobAttempt {
    /// Job id.
    pub id: JobId,
    /// The retry count the job was fetched at.
    pub retry_count: u32,
}

impl JobAttempt {
    /// The fence key the SQL compares with `id::text || ':' || retry_count::text`.
    pub(crate) fn fence_key(&self) -> String {
        format!(
            "{}:{}",
            self.id.as_uuid().hyphenated(),
            self.retry_count
        )
    }
}

impl From<&Job> for JobAttempt {
    fn from(job: &Job) -> Self {
        Self {
            id: job.id(),
            retry_count: job.retry_count(),
        }
    }
}

/// The jobs a command targets: plain ids, or attempts that fence it to the claim that was fetched.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum JobRefs {
    /// Any job with these ids.
    Ids(Vec<JobId>),
    /// Only jobs still active under these attempts.
    Attempts(Vec<JobAttempt>),
}

impl JobRefs {
    /// The ids targeted, in the order given.
    pub fn ids(&self) -> Vec<JobId> {
        match self {
            Self::Ids(ids) => ids.clone(),
            Self::Attempts(attempts) => attempts.iter().map(|attempt| attempt.id).collect(),
        }
    }

    /// How many jobs are targeted.
    pub fn len(&self) -> usize {
        match self {
            Self::Ids(ids) => ids.len(),
            Self::Attempts(attempts) => attempts.len(),
        }
    }

    /// Whether no job is targeted.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The fence keys, when the targets are attempts.
    pub(crate) fn fence(&self) -> Option<Vec<String>> {
        match self {
            Self::Ids(_) => None,
            Self::Attempts(attempts) => Some(attempts.iter().map(JobAttempt::fence_key).collect()),
        }
    }
}

impl From<JobId> for JobRefs {
    fn from(id: JobId) -> Self {
        Self::Ids(vec![id])
    }
}

impl From<Vec<JobId>> for JobRefs {
    fn from(ids: Vec<JobId>) -> Self {
        Self::Ids(ids)
    }
}

impl From<&Vec<JobId>> for JobRefs {
    fn from(ids: &Vec<JobId>) -> Self {
        Self::Ids(ids.clone())
    }
}

impl From<&[JobId]> for JobRefs {
    fn from(ids: &[JobId]) -> Self {
        Self::Ids(ids.to_vec())
    }
}

impl<const N: usize> From<&[JobId; N]> for JobRefs {
    fn from(ids: &[JobId; N]) -> Self {
        Self::Ids(ids.to_vec())
    }
}

impl From<JobAttempt> for JobRefs {
    fn from(attempt: JobAttempt) -> Self {
        Self::Attempts(vec![attempt])
    }
}

impl From<Vec<JobAttempt>> for JobRefs {
    fn from(attempts: Vec<JobAttempt>) -> Self {
        Self::Attempts(attempts)
    }
}

impl From<&[JobAttempt]> for JobRefs {
    fn from(attempts: &[JobAttempt]) -> Self {
        Self::Attempts(attempts.to_vec())
    }
}

impl From<&Vec<JobAttempt>> for JobRefs {
    fn from(attempts: &Vec<JobAttempt>) -> Self {
        Self::Attempts(attempts.clone())
    }
}

impl From<&Job> for JobRefs {
    fn from(job: &Job) -> Self {
        Self::Attempts(vec![job.into()])
    }
}

impl From<&[Job]> for JobRefs {
    fn from(jobs: &[Job]) -> Self {
        Self::Attempts(jobs.iter().map(JobAttempt::from).collect())
    }
}

impl From<&Vec<Job>> for JobRefs {
    fn from(jobs: &Vec<Job>) -> Self {
        jobs.as_slice().into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_not_fenced() {
        let id = JobId::random();
        let refs = JobRefs::from(&[id]);
        assert_eq!(refs.ids(), vec![id]);
        assert_eq!(refs.fence(), None);
    }

    #[test]
    fn attempts_fence_on_id_and_retry_count() {
        let id = "A1B2C3D4-0000-4000-8000-000000000001"
            .parse::<JobId>()
            .unwrap();
        let refs = JobRefs::from(JobAttempt { id, retry_count: 2 });
        assert_eq!(refs.ids(), vec![id]);
        assert_eq!(
            refs.fence(),
            Some(vec![
                "a1b2c3d4-0000-4000-8000-000000000001:2".to_string()
            ])
        );
    }

    #[test]
    fn empty_targets() {
        assert!(JobRefs::from(Vec::<JobId>::new()).is_empty());
        assert_eq!(
            JobRefs::from(vec![JobAttempt {
                id: JobId::nil(),
                retry_count: 0
            }])
            .len(),
            1
        );
    }
}

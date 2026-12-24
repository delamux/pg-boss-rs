use std::{error::Error, time::Duration};

use serde_json::Value;

use super::{JobId, JobResult, Permanent, Unavailable};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Failure {
    Retry,
    Terminal,
    Postpone(Option<Duration>),
}

impl Failure {
    pub(crate) fn of(error: &(dyn Error + 'static)) -> Self {
        let chain = || std::iter::successors(Some(error), |&error| error.source());
        if chain().any(|error| error.is::<Permanent>()) {
            return Self::Terminal;
        }
        chain()
            .find_map(|error| error.downcast_ref::<Unavailable>())
            .map_or(Self::Retry, |unavailable| {
                Self::Postpone(unavailable.delay())
            })
    }

    pub(crate) fn result(self, id: JobId, output: Value) -> JobResult {
        match self {
            Self::Retry => JobResult::failed(id, output),
            Self::Terminal => JobResult::dead_letter(id, output),
            Self::Postpone(delay) => JobResult::postponed(id, output, delay),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{error::Error, fmt, time::Duration};

    use super::*;
    use crate::domain::{Permanent, Unavailable};

    #[derive(Debug)]
    struct Wrapper(Box<dyn Error + Send + Sync>);

    impl fmt::Display for Wrapper {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("wrapped")
        }
    }

    impl Error for Wrapper {
        fn source(&self) -> Option<&(dyn Error + 'static)> {
            Some(self.0.as_ref())
        }
    }

    fn failure_of(error: impl Into<Box<dyn Error + Send + Sync>>) -> Failure {
        Failure::of(error.into().as_ref())
    }

    #[test]
    fn an_ordinary_error_is_retried() {
        assert_eq!(failure_of("timeout"), Failure::Retry);
    }

    #[test]
    fn a_permanent_error_is_terminal() {
        assert_eq!(
            failure_of(Permanent::new("card declined")),
            Failure::Terminal
        );
    }

    #[test]
    fn an_unavailable_error_waits_for_the_queue_delay() {
        assert_eq!(
            failure_of(Unavailable::new("resend is down")),
            Failure::Postpone(None)
        );
    }

    #[test]
    fn an_unavailable_error_waits_as_long_as_it_asks() {
        let error = Unavailable::new("rate limited").retry_after(Duration::from_secs(30));
        assert_eq!(
            failure_of(error),
            Failure::Postpone(Some(Duration::from_secs(30)))
        );
    }

    #[test]
    fn markers_are_found_anywhere_in_the_source_chain() {
        let unavailable = Wrapper(Box::new(Unavailable::new(
            "resend is down",
        )));
        let permanent = Wrapper(Box::new(Permanent::new(
            "card declined",
        )));
        assert_eq!(
            failure_of(unavailable),
            Failure::Postpone(None)
        );
        assert_eq!(failure_of(permanent), Failure::Terminal);
    }

    #[test]
    fn a_permanent_error_wins_over_an_unavailable_one() {
        let inner_permanent = Unavailable::new(Permanent::new("bad address"));
        let outer_permanent = Permanent::new(Unavailable::new("resend is down"));
        assert_eq!(
            failure_of(inner_permanent),
            Failure::Terminal
        );
        assert_eq!(
            failure_of(outer_permanent),
            Failure::Terminal
        );
    }

    #[test]
    fn each_failure_settles_a_job_its_own_way() {
        let id = JobId::random();
        let output = serde_json::json!({"message": "down"});
        let delay = Some(Duration::from_secs(30));
        assert_eq!(
            Failure::Retry.result(id, output.clone()),
            JobResult::failed(id, output.clone())
        );
        assert_eq!(
            Failure::Terminal.result(id, output.clone()),
            JobResult::dead_letter(id, output.clone())
        );
        assert_eq!(
            Failure::Postpone(delay).result(id, output.clone()),
            JobResult::postponed(id, output, delay)
        );
    }
}

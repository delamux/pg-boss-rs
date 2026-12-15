//! The transactional batches running in this process, so a settle a handler runs through the
//! transaction it was handed is told apart from one that took the claim away.
//!
//! A transactional worker completes its batch on the handler's transaction, and that completion
//! only lands on jobs still active. A handler may settle some of them itself first, through
//! [`PgBoss::on`](crate::PgBoss::on) on that transaction: those are the handler's, and the batch
//! commits. Any other job missing from the completion lost its claim while the handler ran, and
//! the batch rolls back. Telling the two apart needs to know which settles ran on the batch's
//! own session; each batch is recorded here by it.

use std::collections::{HashMap, HashSet};

use super::{CommandResponse, JobAttempt, JobId, JobRefs};

/// A database session, as `pg_backend_pid()` reports it. A transaction runs on one session from
/// begin to end, so it identifies the transaction while it is open.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct SessionId(i32);

impl From<i32> for SessionId {
    fn from(pid: i32) -> Self {
        Self(pid)
    }
}

/// Which opening of a session's batch a registration belongs to, so closing a batch late never
/// removes a newer batch that reuses the session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BatchTicket(u64);

#[derive(Debug)]
struct Batch {
    ticket: BatchTicket,
    /// The retry count each job of the batch was fetched at.
    claims: HashMap<JobId, u32>,
    /// The batch's jobs the handler settled through the batch's transaction.
    settled: HashSet<JobId>,
}

/// The transactional batches open in this process, by the session each runs on.
#[derive(Debug, Default)]
pub(crate) struct HandlerBatches {
    by_session: HashMap<SessionId, Batch>,
    issued: u64,
}

impl HandlerBatches {
    /// Records a batch opened on `session`, holding `claims`.
    pub(crate) fn open(
        &mut self,
        session: SessionId,
        claims: impl IntoIterator<Item = JobAttempt>,
    ) -> BatchTicket {
        self.issued += 1;
        let ticket = BatchTicket(self.issued);
        let claims = claims
            .into_iter()
            .map(|attempt| (attempt.id, attempt.retry_count))
            .collect();
        self.by_session.insert(
            session,
            Batch {
                ticket,
                claims,
                settled: HashSet::new(),
            },
        );
        ticket
    }

    /// Whether any of `ids` belongs to an open batch: only then can a settle be a handler's own.
    pub(crate) fn claims_any(&self, ids: &[JobId]) -> bool {
        self.by_session
            .values()
            .any(|batch| ids.iter().any(|id| batch.claims.contains_key(id)))
    }

    /// Fences a handler's settle by plain ids to the attempts its batch holds, when `session` is a
    /// batch's and every id is one of its jobs. A handler whose claim lapsed and was claimed again
    /// would otherwise settle the newer attempt and have it counted as its own. Anything else is
    /// returned as given: a settle reaching beyond the batch holds no claim to fence it to.
    pub(crate) fn fence(&self, session: SessionId, jobs: JobRefs) -> JobRefs {
        match jobs {
            JobRefs::Ids(ids) => self
                .by_session
                .get(&session)
                .and_then(|batch| {
                    ids.iter()
                        .map(|id| {
                            batch.claims.get(id).map(|retry_count| JobAttempt {
                                id: *id,
                                retry_count: *retry_count,
                            })
                        })
                        .collect::<Option<Vec<_>>>()
                })
                .map_or(JobRefs::Ids(ids), JobRefs::Attempts),
            attempts => attempts,
        }
    }

    /// Records the batch jobs a settle on `session` landed on as settled by the handler.
    pub(crate) fn record(&mut self, session: SessionId, response: &CommandResponse) {
        let Some(batch) = self.by_session.get_mut(&session) else {
            return;
        };
        let landed = response.landed();
        let ours = landed
            .into_iter()
            .filter(|id| batch.claims.contains_key(id));
        batch.settled.extend(ours);
    }

    /// Closes the batch `ticket` opened on `session`, returning the jobs its handler settled.
    pub(crate) fn close(&mut self, session: SessionId, ticket: BatchTicket) -> HashSet<JobId> {
        match self.by_session.get(&session) {
            Some(batch) if batch.ticket == ticket => self
                .by_session
                .remove(&session)
                .map(|batch| batch.settled)
                .unwrap_or_default(),
            _ => HashSet::new(),
        }
    }
}

/// How many of a batch's `ids` neither the worker's completion (`completed` rows) nor the
/// handler's own settles account for: claims lost while the handler ran.
pub(crate) fn unaccounted(
    ids: &[JobId],
    completed: u64,
    settled_by_handler: &HashSet<JobId>,
) -> usize {
    let by_handler = ids
        .iter()
        .filter(|id| settled_by_handler.contains(id))
        .count();
    let accounted = usize::try_from(completed)
        .unwrap_or(usize::MAX)
        .saturating_add(by_handler);
    ids.len().saturating_sub(accounted)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SESSION: SessionId = SessionId(41);
    const OTHER: SessionId = SessionId(42);

    fn attempt(retry_count: u32) -> JobAttempt {
        JobAttempt {
            id: JobId::random(),
            retry_count,
        }
    }

    fn landed(ids: &[JobId]) -> CommandResponse {
        CommandResponse::settled(
            ids,
            i64::try_from(ids.len()).unwrap(),
            ids.to_vec(),
        )
    }

    #[test]
    fn a_settle_on_the_batch_session_counts_as_the_handlers() {
        let mut batches = HandlerBatches::default();
        let job = attempt(0);
        let ticket = batches.open(SESSION, [job]);
        batches.record(SESSION, &landed(&[job.id]));
        assert_eq!(
            batches.close(SESSION, ticket),
            HashSet::from([job.id])
        );
    }

    #[test]
    fn a_settle_on_another_session_is_not_the_handlers() {
        let mut batches = HandlerBatches::default();
        let job = attempt(0);
        let ticket = batches.open(SESSION, [job]);
        batches.record(OTHER, &landed(&[job.id]));
        assert!(batches.close(SESSION, ticket).is_empty());
    }

    #[test]
    fn only_the_ids_a_settle_landed_on_are_recorded() {
        let mut batches = HandlerBatches::default();
        let (first, second) = (attempt(0), attempt(0));
        let ticket = batches.open(SESSION, [first, second]);
        let response = CommandResponse::settled(
            &[first.id, second.id],
            1,
            vec![second.id],
        );
        batches.record(SESSION, &response);
        assert_eq!(
            batches.close(SESSION, ticket),
            HashSet::from([second.id])
        );
    }

    #[test]
    fn a_short_settle_without_ids_records_nothing() {
        let mut batches = HandlerBatches::default();
        let (first, second) = (attempt(0), attempt(0));
        let ticket = batches.open(SESSION, [first, second]);
        batches.record(
            SESSION,
            &CommandResponse::new(&[first.id, second.id], 1),
        );
        assert!(batches.close(SESSION, ticket).is_empty());
    }

    #[test]
    fn jobs_outside_the_batch_are_not_recorded() {
        let mut batches = HandlerBatches::default();
        let (job, stranger) = (attempt(0), JobId::random());
        let ticket = batches.open(SESSION, [job]);
        batches.record(SESSION, &landed(&[stranger]));
        assert!(batches.close(SESSION, ticket).is_empty());
    }

    #[test]
    fn plain_ids_of_the_batch_are_fenced_to_its_attempts() {
        let mut batches = HandlerBatches::default();
        let job = attempt(3);
        batches.open(SESSION, [job]);
        assert_eq!(
            batches.fence(SESSION, JobRefs::Ids(vec![job.id])),
            JobRefs::Attempts(vec![job])
        );
    }

    #[test]
    fn ids_reaching_beyond_the_batch_or_its_session_are_left_alone() {
        let mut batches = HandlerBatches::default();
        let job = attempt(1);
        batches.open(SESSION, [job]);
        let wider = JobRefs::Ids(vec![job.id, JobId::random()]);
        assert_eq!(
            batches.fence(SESSION, wider.clone()),
            wider
        );
        let elsewhere = JobRefs::Ids(vec![job.id]);
        assert_eq!(
            batches.fence(OTHER, elsewhere.clone()),
            elsewhere
        );
    }

    #[test]
    fn attempts_given_are_kept() {
        let mut batches = HandlerBatches::default();
        let job = attempt(2);
        batches.open(SESSION, [job]);
        let given = JobRefs::Attempts(vec![attempt(0)]);
        assert_eq!(
            batches.fence(SESSION, given.clone()),
            given
        );
    }

    #[test]
    fn claims_any_looks_at_every_open_batch() {
        let mut batches = HandlerBatches::default();
        let job = attempt(0);
        assert!(!batches.claims_any(&[job.id]));
        batches.open(OTHER, [job]);
        assert!(batches.claims_any(&[JobId::random(), job.id]));
        assert!(!batches.claims_any(&[JobId::random()]));
    }

    #[test]
    fn closing_a_stale_ticket_leaves_the_newer_batch_open() {
        let mut batches = HandlerBatches::default();
        let (old, new) = (attempt(0), attempt(0));
        let stale = batches.open(SESSION, [old]);
        let current = batches.open(SESSION, [new]);
        batches.record(SESSION, &landed(&[new.id]));
        assert!(batches.close(SESSION, stale).is_empty());
        assert_eq!(
            batches.close(SESSION, current),
            HashSet::from([new.id])
        );
    }

    #[test]
    fn unaccounted_counts_what_neither_side_settled() {
        let ids: Vec<JobId> = (0..3).map(|_| JobId::random()).collect();
        assert_eq!(unaccounted(&ids, 3, &HashSet::new()), 0);
        assert_eq!(
            unaccounted(&ids, 2, &HashSet::from([ids[0]])),
            0
        );
        assert_eq!(unaccounted(&ids, 1, &HashSet::new()), 2);
        assert_eq!(
            unaccounted(
                &ids,
                1,
                &HashSet::from([JobId::random()])
            ),
            2
        );
    }
}

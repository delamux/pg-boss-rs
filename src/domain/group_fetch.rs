//! The rules of a fetch with a group option: when the bounded window is enough, when the group
//! hop or the full scan fetches the rest, and which claims a racing fetch hands back.

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use super::{GroupConcurrency, Job, JobDetails, QueueName};
use crate::domain::JobId;

/// A group window reads at least this many waiting jobs, or 4 batches.
pub(crate) const MIN_WINDOW: u32 = 500;
/// A group hop stops once this many visited groups can take a job.
pub(crate) const MAX_HOP_GROUPS: u32 = 50;
/// The most waiting groups one group hop visits, skipped ones included.
pub(crate) const MAX_HOP_VISITS: u32 = 500;
/// How often, per queue and option set, a short group fetch runs the full scan in place of the
/// hop. A full scan that claims an ungrouped job runs again on the next short fetch.
pub(crate) const FULL_SCAN_EVERY: Duration = Duration::from_secs(60);
/// Fetches that all handed their jobs back try again, at most this many times.
pub(crate) const RACE_RETRIES: u32 = 3;
/// The longest random pause before such a retry, so one of the racers wins.
pub(crate) const RACE_JITTER: Duration = Duration::from_millis(50);

/// How many waiting jobs the window of a batch of `limit` reads.
pub(crate) fn window_size(limit: u32) -> u32 {
    MIN_WINDOW.max(limit.saturating_mul(4))
}

/// What the window step reported beside its claims.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WindowStatus {
    /// Jobs the lock step took.
    pub(crate) locked: u32,
    /// Waiting jobs in the window, when the batch came up short.
    pub(crate) read: Option<u32>,
    /// Of those, the ones the group filters removed.
    pub(crate) filtered: Option<u32>,
    /// Whether the group index is valid, so the hop can use it.
    pub(crate) index_ready: Option<bool>,
}

/// What follows a window that came up short.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NextStep {
    /// The window filled the batch, or held every waiting job.
    Done,
    /// Visit the waiting groups past the window through the group index.
    Hop,
    /// Scan every waiting job, as a fetch without a group option does.
    FullScan,
}

impl WindowStatus {
    /// The step after the window, given whether this fetch's full scan is due.
    pub(crate) fn next_step(&self, limit: u32, window: u32, full_scan_due: bool) -> NextStep {
        let short = self.locked < limit && self.read.is_some_and(|read| read >= window);
        let hop =
            self.filtered.is_some_and(|filtered| filtered > 0) && self.index_ready.unwrap_or(false);
        match (short, hop && !full_scan_due) {
            (false, _) => NextStep::Done,
            (true, true) => NextStep::Hop,
            (true, false) => NextStep::FullScan,
        }
    }
}

/// The options that change which jobs a full scan can reach: each set keeps its own timer.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct FullScanKey {
    pub(crate) name: QueueName,
    pub(crate) min_priority: Option<i32>,
    pub(crate) max_priority: Option<i32>,
    pub(crate) ignore_start_after: bool,
}

/// Per client: the last group each queue's hop visited, and when each full scan last ran.
#[derive(Debug, Default)]
pub(crate) struct GroupFetchState {
    cursors: HashMap<QueueName, String>,
    full_scans: HashMap<FullScanKey, Instant>,
}

impl GroupFetchState {
    /// Whether the full scan is due at `now`.
    pub(crate) fn full_scan_due(&self, key: &FullScanKey, now: Instant) -> bool {
        self.full_scans
            .get(key)
            .is_none_or(|last| now.duration_since(*last) >= FULL_SCAN_EVERY)
    }

    /// Records a full scan as it starts, so concurrent fetches take the hop and a scan that keeps
    /// failing runs at most once a period.
    pub(crate) fn ran_full_scan(&mut self, key: &FullScanKey, now: Instant) {
        self.full_scans.insert(key.clone(), now);
    }

    /// Lets the next short fetch run the full scan again: more ungrouped jobs may wait behind the
    /// one it claimed, and the hop never reads them.
    pub(crate) fn rescan(&mut self, key: &FullScanKey) {
        self.full_scans.remove(key);
    }

    /// Where the queue's next hop starts.
    pub(crate) fn cursor(&self, name: &QueueName) -> Option<String> {
        self.cursors.get(name).cloned()
    }

    /// Records the last group a hop visited.
    pub(crate) fn advance(&mut self, name: &QueueName, cursor: Option<String>) {
        if let Some(cursor) = cursor {
            self.cursors.insert(name.clone(), cursor);
        }
    }
}

/// The groups a worker with a local group limit holds jobs of, for the hop to leave room by.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct LocalSnapshot {
    /// The highest local limit any tier allows.
    pub(crate) max_limit: u32,
    /// Jobs held per group.
    pub(crate) active: HashMap<String, u32>,
}

impl LocalSnapshot {
    /// Counts the window's claims too, which the worker has not counted yet.
    pub(crate) fn with_claims<'a>(mut self, groups: impl IntoIterator<Item = &'a str>) -> Self {
        groups
            .into_iter()
            .for_each(|group| *self.active.entry(group.to_string()).or_default() += 1);
        self
    }

    /// Groups with no local room left, which the rest of the fetch skips.
    pub(crate) fn full(&self) -> Vec<String> {
        self.active
            .iter()
            .filter(|(_, count)| **count >= self.max_limit)
            .map(|(group, _)| group.clone())
            .collect()
    }

    /// The held counts as the JSON object the hop reads.
    pub(crate) fn active_json(&self) -> String {
        serde_json::json!(self.active).to_string()
    }
}

/// A job a fetch claimed, as the group checks see it.
pub(crate) trait Claimed {
    fn job(&self) -> &Job;
}

impl Claimed for Job {
    fn job(&self) -> &Job {
        self
    }
}

impl Claimed for JobDetails {
    fn job(&self) -> &Job {
        &self.job
    }
}

/// The claims to hand back because their group runs past its limit, counted after the fetch
/// committed: of two racing fetches, at least the later one sees both. Taken from the end of the
/// batch, so the first-ranked claims stay.
pub(crate) fn excess_claims<T: Claimed>(
    claims: &[T],
    mut running: HashMap<String, u32>,
    limits: &GroupConcurrency,
) -> Vec<JobId> {
    claims
        .iter()
        .rev()
        .map(Claimed::job)
        .filter_map(|job| {
            let group = job.group_id()?;
            let count = running.get(group).copied().unwrap_or_default();
            (count > limits.limit_for(job.group_tier())).then(|| {
                running.insert(group.to_string(), count - 1);
                job.id()
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    fn job(group: Option<&str>, tier: Option<&str>) -> Job {
        Job {
            id: JobId::random(),
            name: QueueName::try_from("q").unwrap(),
            data: serde_json::Value::Null,
            retry_count: 0,
            expire_in: Duration::from_secs(60),
            heartbeat: None,
            group_id: group.map(String::from),
            group_tier: tier.map(String::from),
            trace_context: None,
            signal: Default::default(),
        }
    }

    #[test]
    fn the_window_reads_at_least_four_batches() {
        assert_eq!(window_size(1), 500);
        assert_eq!(window_size(200), 800);
    }

    #[test]
    fn a_full_window_or_a_short_backlog_ends_the_fetch() {
        let full = WindowStatus {
            locked: 5,
            read: None,
            filtered: None,
            index_ready: None,
        };
        assert_eq!(
            full.next_step(5, 500, true),
            NextStep::Done
        );
        let drained = WindowStatus {
            locked: 1,
            read: Some(120),
            filtered: Some(80),
            index_ready: Some(true),
        };
        assert_eq!(
            drained.next_step(5, 500, false),
            NextStep::Done
        );
    }

    #[test]
    fn a_filtered_window_hops_unless_the_full_scan_is_due() {
        let filtered = WindowStatus {
            locked: 0,
            read: Some(500),
            filtered: Some(500),
            index_ready: Some(true),
        };
        assert_eq!(
            filtered.next_step(1, 500, false),
            NextStep::Hop
        );
        assert_eq!(
            filtered.next_step(1, 500, true),
            NextStep::FullScan
        );
        let no_index = WindowStatus {
            index_ready: Some(false),
            ..filtered
        };
        assert_eq!(
            no_index.next_step(1, 500, false),
            NextStep::FullScan
        );
        let unfiltered = WindowStatus {
            filtered: Some(0),
            ..filtered
        };
        assert_eq!(
            unfiltered.next_step(1, 500, false),
            NextStep::FullScan
        );
    }

    #[test]
    fn the_full_scan_runs_once_a_period_unless_rescanned() {
        let key = FullScanKey {
            name: QueueName::try_from("q").unwrap(),
            min_priority: None,
            max_priority: None,
            ignore_start_after: false,
        };
        let mut state = GroupFetchState::default();
        let now = Instant::now();
        assert!(state.full_scan_due(&key, now));
        state.ran_full_scan(&key, now);
        assert!(!state.full_scan_due(&key, now + Duration::from_secs(30)));
        assert!(state.full_scan_due(&key, now + FULL_SCAN_EVERY));
        state.rescan(&key);
        assert!(state.full_scan_due(&key, now + Duration::from_secs(1)));
    }

    #[test]
    fn hands_back_the_last_claims_past_the_limit() {
        let limits = GroupConcurrency::with_tiers(1, BTreeMap::from([("gold".into(), 2)])).unwrap();
        let claims = [
            job(Some("a"), None),
            job(Some("a"), None),
            job(None, None),
            job(Some("g"), Some("gold")),
        ];
        let running = HashMap::from([("a".to_string(), 2), ("g".to_string(), 2)]);
        let excess = excess_claims(&claims, running, &limits);
        assert_eq!(excess, vec![claims[1].id()]);
    }

    #[test]
    fn the_local_snapshot_counts_the_window_claims() {
        let snapshot = LocalSnapshot {
            max_limit: 2,
            active: HashMap::from([("a".to_string(), 1)]),
        }
        .with_claims(["a", "b"]);
        assert_eq!(snapshot.full(), vec!["a".to_string()]);
        assert_eq!(snapshot.active.get("b"), Some(&1));
    }
}

use std::collections::{BTreeMap, HashMap};

use super::Job;
use crate::Error;

/// How many jobs of one group may run at once: a default, and optional limits per group tier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupConcurrency {
    pub(crate) default: u32,
    pub(crate) tiers: BTreeMap<String, u32>,
}

impl GroupConcurrency {
    /// The same limit for every group.
    pub fn new(default: u32) -> Result<Self, Error> {
        Self::with_tiers(default, BTreeMap::new())
    }

    /// A default limit, overridden for groups of the named tiers.
    pub fn with_tiers(default: u32, tiers: BTreeMap<String, u32>) -> Result<Self, Error> {
        let positive = std::iter::once(&default)
            .chain(tiers.values())
            .all(|limit| *limit >= 1);
        let named = tiers.keys().all(|tier| !tier.is_empty());
        match (positive, named) {
            (true, true) => Ok(Self { default, tiers }),
            (false, _) => Err(Error::InvalidOption {
                option: "group_concurrency",
                rule: "limits must be at least 1",
            }),
            (_, false) => Err(Error::InvalidOption {
                option: "group_concurrency",
                rule: "tier names must not be empty",
            }),
        }
    }

    /// The limit for a group of `tier`.
    pub(crate) fn limit_for(&self, tier: Option<&str>) -> u32 {
        tier.and_then(|tier| self.tiers.get(tier))
            .copied()
            .unwrap_or(self.default)
    }

    /// The highest limit any tier allows: a group is full for every tier only past it.
    pub(crate) fn max_limit(&self) -> u32 {
        self.tiers.values().copied().fold(self.default, u32::max)
    }

    /// The tiers as the JSON object the fetch statement reads.
    pub(crate) fn tiers_json(&self) -> Option<String> {
        (!self.tiers.is_empty()).then(|| serde_json::json!(self.tiers).to_string())
    }
}

/// Jobs of each group running in this process, for a worker's local group limit.
#[derive(Debug, Default)]
pub(crate) struct LocalGroups {
    active: HashMap<String, u32>,
}

impl LocalGroups {
    /// Groups with no room left for a job of any tier, to leave out of the next fetch.
    pub(crate) fn full(&self, limits: &GroupConcurrency) -> Vec<String> {
        let max = limits.max_limit();
        self.active
            .iter()
            .filter(|(_, count)| **count >= max)
            .map(|(group, _)| group.clone())
            .collect()
    }

    /// Splits fetched jobs into those that fit their group's limit, now counted as running, and
    /// those over it, to hand back.
    pub(crate) fn admit<T: super::group_fetch::Claimed>(
        &mut self,
        jobs: Vec<T>,
        limits: &GroupConcurrency,
    ) -> (Vec<T>, Vec<T>) {
        jobs.into_iter().partition(|claim| {
            let job = claim.job();
            match job.group_id() {
                None => true,
                Some(group) => {
                    let count = self.active.entry(group.to_string()).or_default();
                    let fits = *count < limits.limit_for(job.group_tier());
                    *count += u32::from(fits);
                    fits
                }
            }
        })
    }

    /// What the group hop needs to leave room for this worker's limit.
    pub(crate) fn snapshot(&self, limits: &GroupConcurrency) -> super::group_fetch::LocalSnapshot {
        super::group_fetch::LocalSnapshot {
            max_limit: limits.max_limit(),
            active: self.active.clone(),
        }
    }

    /// Stops counting the given jobs' groups once their batch settles.
    pub(crate) fn release(&mut self, jobs: &[Job]) {
        for group in jobs.iter().filter_map(Job::group_id) {
            let Some(count) = self.active.get_mut(group) else {
                continue;
            };
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.active.remove(group);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tiers_override_the_default() {
        let limits = GroupConcurrency::with_tiers(1, BTreeMap::from([("gold".into(), 3)])).unwrap();
        assert_eq!(limits.limit_for(Some("gold")), 3);
        assert_eq!(limits.limit_for(Some("other")), 1);
        assert_eq!(limits.limit_for(None), 1);
        assert_eq!(limits.max_limit(), 3);
        assert_eq!(
            limits.tiers_json().as_deref(),
            Some(r#"{"gold":3}"#)
        );
    }

    #[test]
    fn rejects_zero_limits() {
        assert!(GroupConcurrency::new(0).is_err());
        assert!(GroupConcurrency::with_tiers(1, BTreeMap::from([("t".into(), 0)])).is_err());
    }
}

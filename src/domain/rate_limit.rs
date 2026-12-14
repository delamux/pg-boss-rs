use std::time::{Duration, Instant};

use crate::Error;

/// At most `jobs` jobs started every `per`, across every loop of one `work` call.
///
/// The limit is local to the worker that sets it: two workers, or two instances, with the same
/// limit start up to twice as many jobs. Unused capacity carries over up to one full `per`, so a
/// burst of `jobs` can follow a quiet period.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RateLimit {
    jobs: u32,
    per: Duration,
}

impl RateLimit {
    /// A limit of `jobs` per `per`. Both must be above zero.
    pub fn new(jobs: u32, per: Duration) -> Result<Self, Error> {
        let rule = |rule| Error::InvalidOption {
            option: "rate_limit",
            rule,
        };
        match (jobs, per.is_zero()) {
            (0, _) => Err(rule("jobs must be at least 1")),
            (_, true) => Err(rule("the period must be above zero")),
            _ => Ok(Self { jobs, per }),
        }
    }

    /// Jobs allowed per period.
    pub fn jobs(&self) -> u32 {
        self.jobs
    }

    /// The period.
    pub fn per(&self) -> Duration {
        self.per
    }
}

/// A token bucket: `jobs` tokens, refilled evenly over `per`.
#[derive(Debug)]
pub(crate) struct TokenBucket {
    capacity: f64,
    tokens: f64,
    per_second: f64,
    refilled: Instant,
}

impl TokenBucket {
    /// A full bucket.
    pub(crate) fn new(limit: RateLimit, now: Instant) -> Self {
        let capacity = f64::from(limit.jobs);
        Self {
            capacity,
            tokens: capacity,
            per_second: capacity / limit.per.as_secs_f64(),
            refilled: now,
        }
    }

    fn refill(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.refilled).as_secs_f64();
        self.tokens = (self.tokens + elapsed * self.per_second).min(self.capacity);
        self.refilled = now;
    }

    /// Takes up to `wanted` whole tokens, returning how many it got.
    pub(crate) fn take(&mut self, wanted: u32, now: Instant) -> u32 {
        self.refill(now);
        let granted = self.tokens.floor().min(f64::from(wanted)) as u32;
        self.tokens -= f64::from(granted);
        granted
    }

    /// Returns tokens a fetch did not use.
    pub(crate) fn give_back(&mut self, unused: u32) {
        self.tokens = (self.tokens + f64::from(unused)).min(self.capacity);
    }

    /// How long until a whole token is available.
    pub(crate) fn until_next(&mut self, now: Instant) -> Duration {
        self.refill(now);
        let missing = (1.0 - self.tokens).max(0.0);
        Duration::from_secs_f64(missing / self.per_second)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limit(jobs: u32, millis: u64) -> RateLimit {
        RateLimit::new(jobs, Duration::from_millis(millis)).unwrap()
    }

    #[test]
    fn rejects_empty_limits() {
        assert!(RateLimit::new(0, Duration::from_secs(1)).is_err());
        assert!(RateLimit::new(1, Duration::ZERO).is_err());
    }

    #[test]
    fn starts_full_and_grants_at_most_what_is_left() {
        let now = Instant::now();
        let mut bucket = TokenBucket::new(limit(10, 1000), now);
        assert_eq!(bucket.take(4, now), 4);
        assert_eq!(bucket.take(20, now), 6);
        assert_eq!(bucket.take(1, now), 0);
    }

    #[test]
    fn refills_evenly_up_to_capacity() {
        let now = Instant::now();
        let mut bucket = TokenBucket::new(limit(10, 1000), now);
        assert_eq!(bucket.take(10, now), 10);
        assert_eq!(
            bucket.take(10, now + Duration::from_millis(300)),
            3
        );
        assert_eq!(
            bucket.take(100, now + Duration::from_secs(60)),
            10
        );
    }

    #[test]
    fn unused_tokens_come_back() {
        let now = Instant::now();
        let mut bucket = TokenBucket::new(limit(5, 1000), now);
        assert_eq!(bucket.take(5, now), 5);
        bucket.give_back(3);
        assert_eq!(bucket.take(5, now), 3);
    }

    #[test]
    fn tells_how_long_until_the_next_token() {
        let now = Instant::now();
        let mut bucket = TokenBucket::new(limit(2, 1000), now);
        bucket.take(2, now);
        let wait = bucket.until_next(now);
        assert!((wait.as_secs_f64() - 0.5).abs() < 1e-6);
        assert_eq!(
            bucket.until_next(now + Duration::from_secs(1)),
            Duration::ZERO
        );
    }
}

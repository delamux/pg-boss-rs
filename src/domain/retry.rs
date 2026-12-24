use std::time::Duration;

/// How the delay between retries grows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Backoff {
    /// Every retry waits the same retry delay.
    #[default]
    Fixed,
    /// The delay grows exponentially with each retry, up to `max_delay` when set.
    Exponential {
        /// Upper bound for the computed delay.
        max_delay: Option<Duration>,
    },
}

impl Backoff {
    pub(crate) fn is_exponential(self) -> bool {
        matches!(self, Backoff::Exponential { .. })
    }

    pub(crate) fn max_delay(self) -> Option<Duration> {
        match self {
            Backoff::Fixed => None,
            Backoff::Exponential { max_delay } => max_delay,
        }
    }

    pub(crate) fn from_columns(exponential: bool, max_delay_seconds: Option<i32>) -> Self {
        if !exponential {
            return Backoff::Fixed;
        }
        Backoff::Exponential {
            max_delay: max_delay_seconds.map(seconds),
        }
    }
}

/// A change to an optional setting: keep it, set it, or clear it back to none.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Patch<T> {
    /// Leave the current value as it is.
    #[default]
    Keep,
    /// Replace the value.
    Set(T),
    /// Remove the value.
    Clear,
}

impl<T> Patch<T> {
    pub(crate) fn as_ref(&self) -> Patch<&T> {
        match self {
            Patch::Keep => Patch::Keep,
            Patch::Set(value) => Patch::Set(value),
            Patch::Clear => Patch::Clear,
        }
    }

    pub(crate) fn map<U>(self, transform: impl FnOnce(T) -> U) -> Patch<U> {
        match self {
            Patch::Keep => Patch::Keep,
            Patch::Set(value) => Patch::Set(transform(value)),
            Patch::Clear => Patch::Clear,
        }
    }

    pub(crate) fn is_keep(&self) -> bool {
        matches!(self, Patch::Keep)
    }
}

/// `base` doubled `doublings` times, at most `max`; where doubling would overflow it is `max`.
pub(crate) fn doubled(base: Duration, doublings: u32, max: Duration) -> Duration {
    2u32.checked_pow(doublings)
        .and_then(|factor| base.checked_mul(factor))
        .map_or(max, |delay| delay.min(max))
}

pub(crate) fn seconds(value: i32) -> Duration {
    Duration::from_secs(u64::try_from(value).unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_doubled_delay_grows_from_its_base_up_to_its_max() {
        let base = Duration::from_millis(25);
        let max = Duration::from_millis(400);
        let delays: Vec<u128> = (0..6)
            .map(|doublings| doubled(base, doublings, max).as_millis())
            .collect();
        assert_eq!(delays, [25, 50, 100, 200, 400, 400]);
    }

    #[test]
    fn a_doubled_delay_stays_at_its_max_where_doubling_would_overflow() {
        let max = Duration::from_secs(30);
        assert_eq!(
            doubled(Duration::from_secs(1), u32::MAX, max),
            max
        );
        assert_eq!(doubled(Duration::MAX, 1, max), max);
    }

    #[test]
    fn fixed_backoff_has_no_max_delay() {
        assert_eq!(
            Backoff::from_columns(false, Some(30)),
            Backoff::Fixed
        );
        assert_eq!(Backoff::Fixed.max_delay(), None);
    }

    #[test]
    fn exponential_backoff_keeps_its_max_delay() {
        let backoff = Backoff::from_columns(true, Some(30));
        assert!(backoff.is_exponential());
        assert_eq!(
            backoff.max_delay(),
            Some(Duration::from_secs(30))
        );
    }

    #[test]
    fn patch_maps_only_set_values() {
        assert_eq!(
            Patch::Set(2).map(|value| value * 10),
            Patch::Set(20)
        );
        assert_eq!(
            Patch::<i32>::Clear.map(|value| value * 10),
            Patch::Clear
        );
        assert!(Patch::<i32>::Keep.map(|value| value * 10).is_keep());
    }
}

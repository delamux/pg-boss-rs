use std::time::Duration;

/// Longest margin a refused claim waits past the winner's interval, so its retry lands after the
/// winner's stamp has aged out rather than on it.
const RETRY_MARGIN: Duration = Duration::from_secs(1);

/// How long a client whose interval claim was refused waits before claiming again: until the
/// winner's interval runs out, plus a margin of a quarter interval, at most a second. `elapsed` is
/// the age in seconds of the winner's stamp; unknown, it counts as just stamped.
pub(crate) fn claim_retry_delay(interval: Duration, elapsed: Option<f64>) -> Duration {
    let age = elapsed
        .filter(|seconds| seconds.is_finite() && *seconds > 0.0)
        .map(Duration::from_secs_f64)
        .unwrap_or_default();
    interval.saturating_sub(age) + (interval / 4).min(RETRY_MARGIN)
}

#[cfg(test)]
mod tests {
    use super::*;

    const INTERVAL: Duration = Duration::from_secs(30);

    #[test]
    fn waits_out_the_rest_of_the_winners_interval() {
        assert_eq!(
            claim_retry_delay(INTERVAL, Some(10.0)),
            Duration::from_secs(21)
        );
    }

    #[test]
    fn an_unknown_age_waits_a_full_interval() {
        assert_eq!(
            claim_retry_delay(INTERVAL, None),
            Duration::from_secs(31)
        );
        assert_eq!(
            claim_retry_delay(INTERVAL, Some(f64::NAN)),
            Duration::from_secs(31)
        );
    }

    #[test]
    fn an_expired_claim_retries_after_the_margin() {
        assert_eq!(
            claim_retry_delay(INTERVAL, Some(45.0)),
            Duration::from_secs(1)
        );
    }

    #[test]
    fn a_short_interval_keeps_a_quarter_as_margin() {
        assert_eq!(
            claim_retry_delay(Duration::from_secs(2), Some(1.0)),
            Duration::from_millis(1500)
        );
    }
}

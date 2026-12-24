use std::time::{Duration, Instant};

use crate::Error;

/// Stops a worker from fetching after `failures` batches in a row fail with
/// [`Unavailable`](crate::Unavailable), and lets one job through every `cool_down` to see whether
/// the service is back.
///
/// While it is open the queue's jobs wait untouched instead of each calling a service that is
/// down. Only `Unavailable` counts: any other outcome, a completed batch, an ordinary or a
/// permanent error, starts the count again. Like the rate limit it is local to the `work` call
/// that sets it, shared by its loops. pg-boss on Node.js has no counterpart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CircuitBreaker {
    failures: u32,
    cool_down: Duration,
}

impl CircuitBreaker {
    /// Opens after `failures` unavailable batches in a row and probes every `cool_down`. Both
    /// must be above zero.
    pub fn new(failures: u32, cool_down: Duration) -> Result<Self, Error> {
        let rule = |rule| Error::InvalidOption {
            option: "circuit_breaker",
            rule,
        };
        match (failures, cool_down.is_zero()) {
            (0, _) => Err(rule("failures must be at least 1")),
            (_, true) => Err(rule("the cool down must be above zero")),
            _ => Ok(Self {
                failures,
                cool_down,
            }),
        }
    }

    /// Unavailable batches in a row that open the circuit.
    pub fn failures(&self) -> u32 {
        self.failures
    }

    /// How long an open circuit waits before it lets a job through to probe.
    pub fn cool_down(&self) -> Duration {
        self.cool_down
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Change {
    Opened { cool_down: Duration },
    Closed,
}

// A probe is granted to one fetch only, so only the loop holding it can hand it back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Allowance {
    Batch(u32),
    Probe,
    Wait,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Closed { unavailable: u32 },
    Open { until: Instant },
    Probing,
}

#[derive(Debug)]
pub(crate) struct Circuit {
    breaker: CircuitBreaker,
    state: State,
}

impl Circuit {
    pub(crate) fn new(breaker: CircuitBreaker) -> Self {
        Self {
            breaker,
            state: State::Closed { unavailable: 0 },
        }
    }

    pub(crate) fn allowance(&mut self, wanted: u32, now: Instant) -> Allowance {
        match self.state {
            State::Closed { .. } => Allowance::Batch(wanted),
            State::Open { until } if now >= until => {
                self.state = State::Probing;
                Allowance::Probe
            }
            State::Open { .. } | State::Probing => Allowance::Wait,
        }
    }

    pub(crate) fn wait(&self, now: Instant) -> Duration {
        match self.state {
            State::Open { until } => until.saturating_duration_since(now),
            State::Closed { .. } | State::Probing => Duration::ZERO,
        }
    }

    pub(crate) fn probe_unused(&mut self, now: Instant) {
        if self.state == State::Probing {
            self.state = State::Open { until: now };
        }
    }

    pub(crate) fn unavailable(&mut self, now: Instant) -> Option<Change> {
        let unavailable = match self.state {
            State::Closed { unavailable } => unavailable + 1,
            State::Open { .. } => return None,
            State::Probing => self.breaker.failures,
        };
        if unavailable < self.breaker.failures {
            self.state = State::Closed { unavailable };
            return None;
        }
        self.state = State::Open {
            until: now + self.breaker.cool_down,
        };
        Some(Change::Opened {
            cool_down: self.breaker.cool_down,
        })
    }

    pub(crate) fn recovered(&mut self) -> Option<Change> {
        let was = self.state;
        self.state = State::Closed { unavailable: 0 };
        (!matches!(was, State::Closed { .. })).then_some(Change::Closed)
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;

    const COOL_DOWN: Duration = Duration::from_secs(60);
    const OPENED: Option<Change> = Some(Change::Opened {
        cool_down: COOL_DOWN,
    });

    fn circuit(failures: u32) -> Circuit {
        Circuit::new(CircuitBreaker::new(failures, COOL_DOWN).unwrap())
    }

    fn opened(circuit: &mut Circuit, now: Instant) {
        while circuit.unavailable(now).is_none() {}
    }

    #[test]
    fn needs_at_least_one_failure_and_a_cool_down() {
        assert!(matches!(
            CircuitBreaker::new(0, COOL_DOWN),
            Err(Error::InvalidOption {
                option: "circuit_breaker",
                ..
            })
        ));
        assert!(matches!(
            CircuitBreaker::new(3, Duration::ZERO),
            Err(Error::InvalidOption {
                option: "circuit_breaker",
                ..
            })
        ));
    }

    #[test]
    fn a_closed_circuit_lets_every_job_through() {
        assert_eq!(
            circuit(3).allowance(10, Instant::now()),
            Allowance::Batch(10)
        );
    }

    #[test]
    fn opens_after_as_many_unavailable_batches_in_a_row_as_it_allows() {
        let now = Instant::now();
        let mut circuit = circuit(3);
        assert_eq!(circuit.unavailable(now), None);
        assert_eq!(circuit.unavailable(now), None);
        assert_eq!(circuit.unavailable(now), OPENED);
        assert_eq!(
            circuit.allowance(10, now),
            Allowance::Wait
        );
    }

    #[test]
    fn any_other_outcome_starts_the_count_again() {
        let now = Instant::now();
        let mut circuit = circuit(2);
        circuit.unavailable(now);
        assert_eq!(circuit.recovered(), None);
        assert_eq!(circuit.unavailable(now), None);
        assert_eq!(
            circuit.allowance(10, now),
            Allowance::Batch(10)
        );
    }

    #[test]
    fn a_late_unavailable_batch_neither_reopens_nor_extends_an_open_circuit() {
        let now = Instant::now();
        let mut circuit = circuit(1);
        opened(&mut circuit, now);
        let later = now + Duration::from_secs(30);
        assert_eq!(circuit.unavailable(later), None);
        assert_eq!(
            circuit.wait(later),
            Duration::from_secs(30)
        );
    }

    #[test]
    fn an_open_circuit_says_how_long_until_it_probes() {
        let now = Instant::now();
        let mut circuit = circuit(1);
        opened(&mut circuit, now);
        assert_eq!(
            circuit.wait(now + Duration::from_secs(20)),
            Duration::from_secs(40)
        );
    }

    #[test]
    fn after_the_cool_down_it_grants_a_single_probe() {
        let now = Instant::now();
        let later = now + COOL_DOWN;
        let mut circuit = circuit(1);
        opened(&mut circuit, now);
        assert_eq!(
            circuit.allowance(10, later),
            Allowance::Probe
        );
        assert_eq!(
            circuit.allowance(10, later),
            Allowance::Wait
        );
    }

    #[test]
    fn a_probe_that_finds_the_service_back_closes_it() {
        let now = Instant::now();
        let later = now + COOL_DOWN;
        let mut circuit = circuit(1);
        opened(&mut circuit, now);
        circuit.allowance(10, later);
        assert_eq!(
            circuit.recovered(),
            Some(Change::Closed)
        );
        assert_eq!(
            circuit.allowance(10, later),
            Allowance::Batch(10)
        );
    }

    #[test]
    fn a_probe_that_finds_it_still_unavailable_opens_it_for_another_cool_down() {
        let now = Instant::now();
        let later = now + COOL_DOWN;
        let mut circuit = circuit(3);
        opened(&mut circuit, now);
        circuit.allowance(10, later);
        assert_eq!(circuit.unavailable(later), OPENED);
        assert_eq!(
            circuit.allowance(10, later),
            Allowance::Wait
        );
        assert_eq!(circuit.wait(later), COOL_DOWN);
    }

    #[test]
    fn a_probe_handed_back_unused_can_be_granted_again() {
        let now = Instant::now();
        let later = now + COOL_DOWN;
        let mut circuit = circuit(1);
        opened(&mut circuit, now);
        circuit.allowance(10, later);
        circuit.probe_unused(later);
        assert_eq!(
            circuit.allowance(10, later),
            Allowance::Probe
        );
    }
}

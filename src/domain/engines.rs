//! The one seam between the domain and the libraries it builds on where Rust has nothing of its
//! own: calendars and zones, cron expressions, recurrence rules, bytes written as text, and the runtime's cancellation
//! token behind a job's signal.
//!
//! The domain owns the types and the port ([`Timestamp`](super::Timestamp),
//! [`TimeZone`](super::TimeZone), [`Recurrence`](super::Recurrence)); each engine named here is an
//! adapter type that implements them on one library. Domain code names these aliases and never
//! `crate::adapters`, so replacing a library means writing a new adapter and pointing its alias
//! in `src/adapters/mod.rs` at it. `tests/architecture.rs` keeps it that way.

pub(crate) use crate::{
    adapters::{CronEngine, RuleEngine, text_encoding, time as calendar},
    rt::CancellationToken,
};

#[cfg(test)]
pub(crate) use crate::rt::test;

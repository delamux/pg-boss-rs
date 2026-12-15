//! The schema's lifecycle: installing and migrating it, deferred migration commands, and drift
//! between what is installed and what this release expects.

pub(crate) mod bam;
pub(crate) mod contractor;
pub(crate) mod drifter;
pub(crate) mod migrations;

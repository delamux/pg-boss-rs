//! Migrates an older pg-boss schema to the version this crate needs.

use crate::{
    Error,
    db::{Database, message_contains},
    domain::{SchemaName, defaults::SCHEMA_VERSION},
    plans::migrations,
};

/// What a migration fails with when another instance already ran it: the version assertion divides
/// by zero once the schema is at the target version.
const MIGRATE_RACE_MESSAGE: &str = "division by zero";

/// Runs every migration from `installed` to the latest version in one transaction. Index builds
/// that cannot run in a transaction are left in the `bam` table for [`crate::bam`] to run.
pub(crate) async fn migrate(
    db: &Database,
    schema: &SchemaName,
    installed: i32,
) -> Result<(), Error> {
    let plan = (installed >= migrations::oldest_supported())
        .then(|| migrations::plan(schema, installed))
        .flatten()
        .ok_or(Error::UnsupportedSchemaVersion {
            installed,
            expected: SCHEMA_VERSION,
        })?;
    db.execute_script(plan).await.or_else(|error| {
        message_contains(&error, MIGRATE_RACE_MESSAGE)
            .then_some(())
            .ok_or(error)
    })
}

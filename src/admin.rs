//! Schema administration without a running client: install, migrate, roll back and remove the
//! pg-boss schema, or print the SQL each would run. This is what the `pg-boss` command line uses.
//!
//! A migration run here writes out the index builds it would otherwise leave for BAM, and runs them
//! itself after the migration commits, since no client is left behind to run them.

use crate::{
    Error,
    adapters::sql::PgPool,
    db::{Database, Statement},
    domain::{
        IndexBloat, QueuePolicy, ReindexOptions, SchemaName, StubOwner, defaults::SCHEMA_VERSION,
    },
    plans::{install, migrations, reindex},
};

const CLOCK_FUNCTION: &str = "job_now";

pub use crate::plans::migrations::Partition;

/// The schema version this crate installs and migrates to.
pub const LATEST_VERSION: i32 = SCHEMA_VERSION;

/// The SQL an administration step runs, built without a connection.
pub mod plans {
    use super::{LATEST_VERSION, Partition, SchemaName, install, migrations};

    /// Installs the latest schema, creating the schema itself if missing.
    pub fn create(schema: &SchemaName) -> String {
        install::install(schema)
    }

    /// The oldest installed version a migration can start from.
    pub fn oldest_migratable() -> i32 {
        migrations::oldest_supported()
    }

    /// Migrates from `installed` to the latest version, with the index builds written out for
    /// `job_common` and `partitions` after the transaction. `None` when nothing is pending or
    /// `installed` is older than any migration can start from.
    pub fn migrate(
        schema: &SchemaName,
        installed: i32,
        partitions: &[Partition],
    ) -> Option<String> {
        (installed >= oldest_migratable())
            .then(|| migrations::plan_inline(schema, installed, partitions))
            .flatten()
            .map(|plan| plan.script())
    }

    /// Rolls back from `version` to the one before it; `None` when `version` has no migration
    /// this crate could undo.
    pub fn rollback(schema: &SchemaName, version: i32) -> Option<String> {
        (version <= LATEST_VERSION)
            .then(|| migrations::rollback(schema, version))
            .flatten()
    }

    /// Removes every pg-boss object from a schema it shares with other objects.
    pub fn uninstall(schema: &SchemaName) -> String {
        install::uninstall(schema)
    }
}

/// A migration that committed, but left index builds that failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedBuild {
    /// The error of the build that failed.
    pub error: String,
    /// The failed build and every one after it, to run by hand one at a time.
    pub remaining: Vec<String>,
}

/// How [`SchemaAdmin::migrate`] ended: the migration always committed, but its index builds
/// may not all have run.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "a migration can leave index builds for an operator to run"]
pub enum MigrationOutcome {
    /// The migration and every index build ran.
    Complete,
    /// The migration committed, but an index build failed; it and the builds after it are left.
    BuildsPending(FailedBuild),
}

/// Administration of one pg-boss schema over a connection pool.
#[derive(Debug, Clone)]
pub struct SchemaAdmin {
    db: Database,
    schema: SchemaName,
}

impl SchemaAdmin {
    /// Administers `schema` through `pool`.
    pub fn new(pool: PgPool, schema: SchemaName) -> Self {
        Self {
            db: Database::new(pool),
            schema,
        }
    }

    /// The schema administered.
    pub fn schema(&self) -> &SchemaName {
        &self.schema
    }

    /// The installed schema version, or `None` when pg-boss is not installed.
    pub async fn installed_version(&self) -> Result<Option<i32>, Error> {
        crate::schema::contractor::installed_version(&self.db, &self.schema).await
    }

    /// Installs the latest schema. Another installer winning the race is not an error.
    pub async fn create(&self) -> Result<(), Error> {
        crate::schema::contractor::create(&self.db, &self.schema).await
    }

    /// The partitioned queues, whose tables a migration's index builds also target. Empty when
    /// the queue table cannot be read.
    pub async fn partitions(&self) -> Vec<Partition> {
        Statement::new(install::partitioned_queue_tables(
            &self.schema,
        ))
        .fetch_all::<(String, String)>(&mut self.db.pool())
        .await
        .unwrap_or_default()
        .into_iter()
        .filter_map(|(table, policy)| {
            policy
                .parse::<QueuePolicy>()
                .ok()
                .map(|policy| Partition { table, policy })
        })
        .collect()
    }

    /// Migrates from `installed` to the latest version: the transaction, then each index build on
    /// its own. A failed build stops the rest, which come back for an operator to run.
    pub async fn migrate(&self, installed: i32) -> Result<MigrationOutcome, Error> {
        let partitions = self.partitions().await;
        let plan = (installed >= migrations::oldest_supported())
            .then(|| migrations::plan_inline(&self.schema, installed, &partitions))
            .flatten()
            .ok_or(Error::UnsupportedSchemaVersion {
                installed,
                expected: SCHEMA_VERSION,
            })?;
        self.db.execute_script(plan.transactional).await?;
        for (position, build) in plan.concurrent.iter().enumerate() {
            if let Err(error) = self.db.execute_script(build.clone()).await {
                return Ok(MigrationOutcome::BuildsPending(
                    FailedBuild {
                        error: error.to_string(),
                        remaining: plan.concurrent[position..].to_vec(),
                    },
                ));
            }
        }
        Ok(MigrationOutcome::Complete)
    }

    /// Rolls back from `version` to the version before it.
    pub async fn rollback(&self, version: i32) -> Result<(), Error> {
        let script =
            plans::rollback(&self.schema, version).ok_or(Error::UnsupportedSchemaVersion {
                installed: version,
                expected: SCHEMA_VERSION,
            })?;
        self.db.execute_script(script).await
    }

    /// Job indexes the density check finds bloated, with the default thresholds.
    pub async fn bloated_indexes(&self) -> Result<Vec<IndexBloat>, Error> {
        let thresholds = ReindexOptions::default();
        self.index_rows(
            Statement::new(reindex::bloated_indexes(&self.schema))
                .bind(Option::<Vec<String>>::None)
                .bind(i64::from(thresholds.min_pages))
                .bind(thresholds.max_entries_per_page)
                .bind(thresholds.min_size_ratio),
        )
        .await
    }

    /// Every job index, bloated or not.
    pub async fn job_indexes(&self) -> Result<Vec<IndexBloat>, Error> {
        self.index_rows(
            Statement::new(reindex::job_indexes(&self.schema)).bind(Option::<Vec<String>>::None),
        )
        .await
    }

    async fn index_rows(&self, statement: Statement) -> Result<Vec<IndexBloat>, Error> {
        let rows: Vec<(String, String, i32, f64, i64, bool)> =
            statement.fetch_all(&mut self.db.pool()).await?;
        Ok(rows
            .into_iter()
            .map(
                |(name, table, pages, entries, bytes, owned)| IndexBloat {
                    name,
                    table,
                    pages,
                    entries,
                    bytes,
                    owned,
                },
            )
            .collect())
    }

    /// The statements that rebuild `targets` concurrently, after dropping the stubs interrupted
    /// rebuilds left by `owner`.
    pub async fn reindex_commands(
        &self,
        targets: &[IndexBloat],
        owner: StubOwner,
    ) -> Result<Vec<String>, Error> {
        let leftovers: Vec<String> = Statement::new(reindex::reindex_leftovers(
            &self.schema,
            owner,
        ))
        .bind(Option::<Vec<String>>::None)
        .fetch_scalars(&mut self.db.pool())
        .await?;
        Ok(reindex::reindex_commands(
            &self.schema,
            targets.iter().map(|index| index.name.as_str()),
            &leftovers,
        ))
    }

    /// Runs one statement on its own, outside any transaction.
    pub async fn execute(&self, statement: &str) -> Result<(), Error> {
        self.db.execute_script(statement.to_string()).await
    }

    /// Whether `job_now()` no longer reads the real clock: a test clock left installed by a run
    /// killed before it restored it.
    pub async fn clock_overridden(&self) -> Result<bool, Error> {
        let body: Option<String> = Statement::new(
            "SELECT p.prosrc FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = $1 AND p.proname = $2",
        )
        .bind(self.schema.resolved())
        .bind(CLOCK_FUNCTION)
        .fetch_optional_scalar(&mut self.db.pool())
        .await?;
        Ok(body.is_some_and(|body| body.trim() != install::CLOCK_FUNCTION_BODY))
    }

    /// Restores `job_now()` to read the real clock.
    pub async fn restore_clock(&self) -> Result<(), Error> {
        self.db.execute_script(self.restore_clock_statement()).await
    }

    /// The statement that restores `job_now()`, for an operator to run by hand.
    pub fn restore_clock_statement(&self) -> String {
        install::clock_function(&self.schema).replacen(
            "CREATE FUNCTION",
            "CREATE OR REPLACE FUNCTION",
            1,
        )
    }

    /// Removes every pg-boss object from the schema.
    pub async fn uninstall(&self) -> Result<(), Error> {
        self.db.execute_script(plans::uninstall(&self.schema)).await
    }
}

use crate::{
    Error, PgBoss,
    domain::{ReindexOptions, ReindexReport, SchemaDriftReport},
    maintenance::nurse,
    schema::drifter,
};

impl PgBoss {
    /// Compares the installed schema with the one this crate creates for the same queues: tables,
    /// columns, indexes, constraints, functions, partitions and the job state enum.
    pub async fn detect_schema_drift(&self) -> Result<SchemaDriftReport, Error> {
        drifter::detect(self).await
    }

    /// The statements that would rebuild bloated job indexes (every job index with `force`), for an
    /// operator to run where this client cannot. Stale stubs of interrupted rebuilds are dropped first.
    /// Uses the default thresholds and no size cap; see [`PgBoss::reindex_commands_with`].
    pub async fn reindex_commands(&self) -> Result<Vec<String>, Error> {
        nurse::reindex_commands(self, None).await
    }

    /// Like [`PgBoss::reindex_commands`], with `options`' thresholds, and leaving out indexes
    /// larger than its size cap.
    pub async fn reindex_commands_with(
        &self,
        options: ReindexOptions,
    ) -> Result<Vec<String>, Error> {
        nurse::reindex_commands(self, Some(options)).await
    }

    /// Runs one job-index maintenance pass now with these options; with `force` it rebuilds every
    /// owned job index under the size cap and ignores the shared interval.
    pub async fn reindex(&self, options: ReindexOptions) -> Result<ReindexReport, Error> {
        nurse::run(self, Some(options), None).await
    }
}

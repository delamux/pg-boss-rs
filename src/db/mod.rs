//! The SQL port: what the crate asks of a database driver. Statements are built from the plans'
//! SQL text plus typed parameters, run on a [`Db`], and their rows read back through
//! [`FromRow`]. The adapter in `crate::adapters::sql` implements it.

mod row;
pub(crate) mod rows;
mod statement;

use std::future::Future;

pub(crate) use row::{FromRow, RowReader, SqlColumn, from_row};
pub(crate) use statement::Statement;

use crate::{
    Error,
    adapters::sql::{self, PgConnection, PgPool},
    domain::SchemaName,
    plans::sql::{lock_prelude, session_limits, try_lock},
};

/// A row as the adapter returns it; read it through [`RowReader`].
pub(crate) type Row = sql::Row;

/// The pool every statement of the client runs on, unless the caller hands it a connection.
#[derive(Debug, Clone)]
pub(crate) struct Database {
    pool: PgPool,
}

impl Database {
    pub(crate) fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub(crate) fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Runs a script of several statements on one connection. A script that fails inside its own
    /// `BEGIN` would hand the connection back mid-transaction, so it is rolled back first.
    pub(crate) async fn execute_script(&self, sql: String) -> Result<(), Error> {
        sql::execute_script(&self.pool, sql).await
    }

    /// Runs `work` in a transaction, committed when `work` succeeds and rolled back when it
    /// fails.
    pub(crate) async fn in_transaction<T>(
        &self,
        work: impl AsyncFnOnce(&mut PgConnection) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let mut transaction = sql::begin(&self.pool).await?;
        let value = work(&mut transaction).await?;
        sql::commit(transaction).await?;
        Ok(value)
    }

    /// Runs `work` in a transaction on one connection that is always rolled back, so nothing it
    /// does survives.
    pub(crate) async fn rolled_back<T>(
        &self,
        work: impl AsyncFnOnce(&mut PgConnection) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let mut connection = sql::acquire(&self.pool).await?;
        sql::rolled_back(&mut connection, work).await
    }

    /// Runs `work` in a transaction holding the advisory lock `key`, waiting for it.
    pub(crate) async fn locked<T>(
        &self,
        schema: &SchemaName,
        key: &str,
        work: impl AsyncFnOnce(&mut PgConnection) -> Result<T, Error>,
    ) -> Result<T, Error> {
        self.in_transaction(async |transaction| {
            transaction.execute_raw(lock_prelude(schema, key)).await?;
            work(transaction).await
        })
        .await
    }

    /// Like [`Database::locked`], but gives up and returns `None` when another session holds the lock.
    pub(crate) async fn try_locked<T>(
        &self,
        schema: &SchemaName,
        key: &str,
        work: impl AsyncFnOnce(&mut PgConnection) -> Result<T, Error>,
    ) -> Result<Option<T>, Error> {
        self.in_transaction(async |transaction| {
            transaction.execute_raw(session_limits()).await?;
            let got: bool = Statement::new(try_lock(schema, key))
                .fetch_scalar(&mut *transaction)
                .await?;
            if !got {
                return Ok(None);
            }
            work(transaction).await.map(Some)
        })
        .await
    }
}

/// Where a statement runs: the pool, where each statement commits on its own, or a connection the
/// caller holds, whose open transaction the statement joins.
pub(crate) trait Db: Send {
    /// Whether a statement's effects are committed once it returns. In-process follow-ups that
    /// announce a write (waking local workers) only make sense then; a caller's transaction may
    /// still roll it back.
    fn autocommits(&self) -> bool;

    /// Runs `statement`, returning how many rows it affected.
    fn execute(&mut self, statement: Statement) -> impl Future<Output = Result<u64, Error>> + Send;

    /// Every row `statement` returns.
    fn fetch_rows(
        &mut self,
        statement: Statement,
    ) -> impl Future<Output = Result<Vec<Row>, Error>> + Send;

    /// The first row `statement` returns; no row is an error.
    fn fetch_row(
        &mut self,
        statement: Statement,
    ) -> impl Future<Output = Result<Row, Error>> + Send;

    /// The first row `statement` returns, if any.
    fn fetch_optional_row(
        &mut self,
        statement: Statement,
    ) -> impl Future<Output = Result<Option<Row>, Error>> + Send;

    /// Runs raw SQL, which may hold several statements and takes no parameters, over the simple
    /// query protocol.
    fn execute_raw(&mut self, sql: String) -> impl Future<Output = Result<(), Error>> + Send;
}

/// A connection that listens for notifications. It also runs statements, so a heartbeat can
/// check the session still listens.
pub(crate) trait Listener: Db + Sized {
    /// Opens a listening connection with the pool's connection settings.
    fn connect(pool: &PgPool) -> impl Future<Output = Result<Self, Error>> + Send;

    /// Starts listening on `channel`.
    fn listen(&mut self, channel: &str) -> impl Future<Output = Result<(), Error>> + Send;

    /// The payload of the next notification. `None` when the connection was lost and opened
    /// again: it listens again, but what was sent meanwhile is lost.
    fn recv(&mut self) -> impl Future<Output = Result<Option<String>, Error>> + Send;
}

#[cfg(test)]
mod tests;

use sqlx::{AssertSqlSafe, PgConnection, PgPool};

use crate::{
    Error,
    domain::SchemaName,
    plans::sql::{lock_prelude, session_limits, try_lock},
};

#[derive(Debug, Clone)]
pub(crate) struct Database {
    pool: PgPool,
}

/// Ends whatever transaction a failed script left open; harmless when none is.
const ROLLBACK: &str = "ROLLBACK";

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
        let mut connection = self.pool.acquire().await?;
        let ran = sqlx::raw_sql(AssertSqlSafe(sql))
            .execute(&mut *connection)
            .await
            .map(drop)
            .map_err(Error::from);
        if ran.is_err()
            && sqlx::raw_sql(AssertSqlSafe(ROLLBACK))
                .execute(&mut *connection)
                .await
                .is_err()
        {
            connection.detach();
        }
        ran
    }
}

impl Database {
    /// Runs `work` in a transaction holding the advisory lock `key`, waiting for it.
    pub(crate) async fn locked<T>(
        &self,
        schema: &SchemaName,
        key: &str,
        work: impl AsyncFnOnce(&mut PgConnection) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let mut transaction = self.pool.begin().await?;
        sqlx::raw_sql(safe(lock_prelude(schema, key)))
            .execute(&mut *transaction)
            .await?;
        let value = work(&mut transaction).await?;
        transaction.commit().await?;
        Ok(value)
    }

    /// Like [`Database::locked`], but gives up and returns `None` when another session holds the lock.
    pub(crate) async fn try_locked<T>(
        &self,
        schema: &SchemaName,
        key: &str,
        work: impl AsyncFnOnce(&mut PgConnection) -> Result<T, Error>,
    ) -> Result<Option<T>, Error> {
        let mut transaction = self.pool.begin().await?;
        sqlx::raw_sql(safe(session_limits()))
            .execute(&mut *transaction)
            .await?;
        let got: bool = sqlx::query_scalar(safe(try_lock(schema, key)))
            .fetch_one(&mut *transaction)
            .await?;
        if !got {
            return Ok(None);
        }
        let value = work(&mut transaction).await?;
        transaction.commit().await?;
        Ok(Some(value))
    }
}

pub(crate) fn safe(sql: String) -> AssertSqlSafe<String> {
    AssertSqlSafe(sql)
}

pub(crate) fn message_contains(error: &Error, fragment: &str) -> bool {
    match error {
        Error::Database(sqlx::Error::Database(database_error)) => {
            database_error.message().contains(fragment)
        }
        _ => false,
    }
}

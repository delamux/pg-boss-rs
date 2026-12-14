//! Running statements and scripts, and reading their rows.

use std::future::Future;

use sqlx::{
    Arguments as _, AssertSqlSafe, Decode, Encode, Executor, PgConnection, PgPool, Postgres,
    Row as _, Transaction, Type,
    error::BoxDynError,
    pool::PoolConnection,
    postgres::{PgArguments, PgRow},
    query::Query,
};

use super::ListenConnection;
use crate::{
    Error,
    db::{Db, RowReader, SqlColumn, Statement},
};

/// Ends whatever transaction a failed script left open; harmless when none is.
const ROLLBACK: &str = "ROLLBACK";

/// A type `sqlx` can bind as a Postgres parameter, borrowed for `'q` at most.
pub(crate) trait Encodable<'q>: Encode<'q, Postgres> + Type<Postgres> {}

impl<'q, T> Encodable<'q> for T where T: Encode<'q, Postgres> + Type<Postgres> {}

/// A type `sqlx` can read from a Postgres column.
pub(crate) trait Decodable: for<'r> Decode<'r, Postgres> + Type<Postgres> {}

impl<T> Decodable for T where T: for<'r> Decode<'r, Postgres> + Type<Postgres> {}

/// A statement's parameters, encoded as they are bound. The first value that fails to encode is
/// kept as the statement's error and reported when it runs, as `sqlx`'s own `bind` does.
pub(crate) struct Arguments(Result<PgArguments, BoxDynError>);

impl Default for Arguments {
    fn default() -> Self {
        Self(Ok(PgArguments::default()))
    }
}

impl Arguments {
    pub(crate) fn add<'q, T: Encodable<'q>>(&mut self, value: T) {
        let failed = self.0.as_mut().ok().and_then(|arguments| {
            let number = arguments.len() + 1;
            arguments
                .add(value)
                .err()
                .map(|error| format!("Encoding argument ${number} failed: {error}"))
        });
        if let Some(failure) = failed {
            self.0 = Err(failure.into());
        }
    }
}

/// The `sqlx` query for a statement, or the error a parameter failed to encode with, which
/// `sqlx` would report the same way when the query ran.
fn query(statement: Statement) -> Result<Query<'static, Postgres, PgArguments>, sqlx::Error> {
    let (sql, Arguments(arguments)) = statement.into_parts();
    arguments
        .map(|arguments| sqlx::query_with(AssertSqlSafe(sql), arguments))
        .map_err(sqlx::Error::Encode)
}

async fn execute<'e>(
    executor: impl Executor<'e, Database = Postgres>,
    statement: Statement,
) -> Result<u64, Error> {
    Ok(query(statement)?.execute(executor).await?.rows_affected())
}

async fn fetch_rows<'e>(
    executor: impl Executor<'e, Database = Postgres>,
    statement: Statement,
) -> Result<Vec<PgRow>, Error> {
    Ok(query(statement)?.fetch_all(executor).await?)
}

async fn fetch_row<'e>(
    executor: impl Executor<'e, Database = Postgres>,
    statement: Statement,
) -> Result<PgRow, Error> {
    Ok(query(statement)?.fetch_one(executor).await?)
}

async fn fetch_optional_row<'e>(
    executor: impl Executor<'e, Database = Postgres>,
    statement: Statement,
) -> Result<Option<PgRow>, Error> {
    Ok(query(statement)?.fetch_optional(executor).await?)
}

async fn run_script<'e>(
    executor: impl Executor<'e, Database = Postgres>,
    sql: String,
) -> Result<(), Error> {
    sqlx::raw_sql(AssertSqlSafe(sql))
        .execute(executor)
        .await
        .map(drop)
        .map_err(Error::from)
}

/// Implements [`Db`] for a type, given how to borrow an executor from it and whether its
/// statements commit on their own.
macro_rules! db {
    ($target:ty, $autocommits:expr, |$this:ident| $executor:expr) => {
        impl Db for $target {
            fn autocommits(&self) -> bool {
                $autocommits
            }

            fn execute(
                &mut self,
                statement: Statement,
            ) -> impl Future<Output = Result<u64, Error>> + Send {
                let $this = self;
                execute($executor, statement)
            }

            fn fetch_rows(
                &mut self,
                statement: Statement,
            ) -> impl Future<Output = Result<Vec<PgRow>, Error>> + Send {
                let $this = self;
                fetch_rows($executor, statement)
            }

            fn fetch_row(
                &mut self,
                statement: Statement,
            ) -> impl Future<Output = Result<PgRow, Error>> + Send {
                let $this = self;
                fetch_row($executor, statement)
            }

            fn fetch_optional_row(
                &mut self,
                statement: Statement,
            ) -> impl Future<Output = Result<Option<PgRow>, Error>> + Send {
                let $this = self;
                fetch_optional_row($executor, statement)
            }

            fn execute_raw(
                &mut self,
                sql: String,
            ) -> impl Future<Output = Result<(), Error>> + Send {
                let $this = self;
                run_script($executor, sql)
            }
        }
    };
}

db!(&PgPool, true, |this| *this);
db!(PgConnection, false, |this| this);
db!(&mut PgConnection, false, |this| {
    &mut **this
});
db!(
    Transaction<'_, Postgres>,
    false,
    |this| &mut **this
);
db!(PooledConnection, true, |this| {
    &mut **this
});
db!(ListenConnection, true, |this| &mut this
    .0);

impl RowReader for PgRow {
    fn get<T: SqlColumn>(&self, column: &str) -> Result<T, Error> {
        Ok(self.try_get(column)?)
    }

    fn get_at<T: SqlColumn>(&self, index: usize) -> Result<T, Error> {
        Ok(self.try_get(index)?)
    }

    fn has(&self, column: &str) -> bool {
        self.try_column(column).is_ok()
    }
}

/// A connection taken from the pool for several statements; it goes back when dropped.
pub(crate) type PooledConnection = PoolConnection<Postgres>;

/// Takes one connection out of the pool.
pub(crate) async fn acquire(pool: &PgPool) -> Result<PooledConnection, Error> {
    Ok(pool.acquire().await?)
}

/// Opens a transaction on a connection of the pool.
pub(crate) async fn begin(pool: &PgPool) -> Result<Transaction<'static, Postgres>, Error> {
    Ok(pool.begin().await?)
}

/// Commits a transaction [`begin`] opened.
pub(crate) async fn commit(transaction: Transaction<'_, Postgres>) -> Result<(), Error> {
    Ok(transaction.commit().await?)
}

/// Runs `work` in a transaction on `connection` that is always rolled back, so nothing it does
/// survives.
pub(crate) async fn rolled_back<T>(
    connection: &mut PgConnection,
    work: impl AsyncFnOnce(&mut PgConnection) -> Result<T, Error>,
) -> Result<T, Error> {
    let mut transaction = sqlx::Connection::begin(connection).await?;
    let value = work(&mut transaction).await?;
    transaction.rollback().await?;
    Ok(value)
}

/// Runs a script of several statements on one connection of the pool. A script that fails inside
/// its own `BEGIN` would hand the connection back mid-transaction, so it is rolled back first; a
/// connection that cannot even roll back is closed instead.
pub(crate) async fn execute_script(pool: &PgPool, sql: String) -> Result<(), Error> {
    let mut connection = pool.acquire().await?;
    let ran = run_script(&mut *connection, sql).await;
    if ran.is_err()
        && run_script(&mut *connection, ROLLBACK.to_string())
            .await
            .is_err()
    {
        connection.detach();
    }
    ran
}

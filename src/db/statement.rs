//! A statement: the SQL text a plan builds plus the parameters bound to it, in order.

use crate::{
    Error, Payload,
    adapters::sql::{Arguments, Encodable},
    db::{Db, FromRow, SqlColumn},
    domain::{BamId, InstanceId, JobId, Timestamp, WarningId, WorkerId},
};

/// A value a statement can bind, borrowed for `'q` at most. The impls below are every type the
/// crate binds; the adapter encodes each one as it is bound, so binding neither boxes nor copies
/// into an enum.
pub(crate) trait SqlParam<'q>: Encodable<'q> {}

/// Text, numbers, flags, JSON, the crate's ids and timestamps, arrays of them, and `NULL`able
/// versions of each.
macro_rules! sql_params {
    ($q:lifetime; $($param:ty),+ $(,)?) => {$(
        impl<$q> SqlParam<$q> for $param {}
        impl<$q> SqlParam<$q> for Option<$param> {}
    )+};
}

sql_params!(
    'q;
    String,
    &'q str,
    i16,
    i32,
    i64,
    f64,
    bool,
    Payload,
    JobId,
    WorkerId,
    InstanceId,
    WarningId,
    BamId,
    Timestamp,
    Vec<String>,
    Vec<&'q str>,
    Vec<&'q String>,
    &'q [String],
    Vec<JobId>,
    &'q [JobId],
);

/// A borrowed value binds as the value it points to.
impl<'q, T: SqlParam<'q>> SqlParam<'q> for &'q T {}

/// SQL text with its parameters, ready to run on a [`Db`].
pub(crate) struct Statement {
    sql: String,
    arguments: Arguments,
}

impl Statement {
    pub(crate) fn new(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            arguments: Arguments::default(),
        }
    }

    /// Binds the next `$n` parameter.
    pub(crate) fn bind<'q>(mut self, value: impl SqlParam<'q>) -> Self {
        self.arguments.add(value);
        self
    }

    /// The SQL text and the encoded parameters, for the adapter that runs them.
    pub(crate) fn into_parts(self) -> (String, Arguments) {
        (self.sql, self.arguments)
    }

    /// Runs the statement, returning how many rows it affected.
    pub(crate) async fn execute(self, db: &mut impl Db) -> Result<u64, Error> {
        db.execute(self).await
    }

    /// Every row the statement returns.
    pub(crate) async fn fetch_all<R: FromRow>(self, db: &mut impl Db) -> Result<Vec<R>, Error> {
        db.fetch_rows(self).await?.iter().map(R::from_row).collect()
    }

    /// The first row; no row is an error.
    pub(crate) async fn fetch_one<R: FromRow>(self, db: &mut impl Db) -> Result<R, Error> {
        db.fetch_row(self).await.and_then(|row| R::from_row(&row))
    }

    /// The first row, if any.
    pub(crate) async fn fetch_optional<R: FromRow>(
        self,
        db: &mut impl Db,
    ) -> Result<Option<R>, Error> {
        db.fetch_optional_row(self)
            .await?
            .as_ref()
            .map(R::from_row)
            .transpose()
    }

    /// The first column of every row.
    pub(crate) async fn fetch_scalars<T: SqlColumn>(
        self,
        db: &mut impl Db,
    ) -> Result<Vec<T>, Error> {
        self.fetch_all::<(T,)>(db)
            .await
            .map(|rows| rows.into_iter().map(|(value,)| value).collect())
    }

    /// The first column of the first row; no row is an error.
    pub(crate) async fn fetch_scalar<T: SqlColumn>(self, db: &mut impl Db) -> Result<T, Error> {
        self.fetch_one::<(T,)>(db).await.map(|(value,)| value)
    }

    /// The first column of the first row, if there is a row.
    pub(crate) async fn fetch_optional_scalar<T: SqlColumn>(
        self,
        db: &mut impl Db,
    ) -> Result<Option<T>, Error> {
        self.fetch_optional::<(T,)>(db)
            .await
            .map(|row| row.map(|(value,)| value))
    }
}

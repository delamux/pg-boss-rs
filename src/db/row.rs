//! Reading the rows a statement returns into the crate's own types.

use serde_json::Value;

use crate::{
    Error,
    adapters::sql::Decodable,
    domain::{BamId, InstanceId, JobId, Timestamp, WarningId, WorkerId},
};

/// A value a column can be read as. The impls below are every type the crate reads; the adapter
/// decodes each one straight from the row.
pub(crate) trait SqlColumn: Decodable + Sized {}

/// Text, numbers, flags, JSON, the crate's ids and timestamps, arrays of them, and `NULL`able
/// versions of each.
macro_rules! sql_columns {
    ($($column:ty),+ $(,)?) => {$(
        impl SqlColumn for $column {}
        impl SqlColumn for Option<$column> {}
    )+};
}

sql_columns!(
    String,
    i16,
    i32,
    i64,
    f64,
    bool,
    Value,
    JobId,
    WorkerId,
    InstanceId,
    WarningId,
    BamId,
    Timestamp,
    Vec<String>,
    Vec<i32>,
    Vec<Option<i32>>,
    Vec<JobId>,
);

/// One row a statement returned.
pub(crate) trait RowReader {
    /// The column named `column`.
    fn get<T: SqlColumn>(&self, column: &str) -> Result<T, Error>;

    /// The column at `index`, counted from 0.
    fn get_at<T: SqlColumn>(&self, index: usize) -> Result<T, Error>;

    /// Whether the row has a column named `column`.
    fn has(&self, column: &str) -> bool;

    /// The column named `column`, or `None` when the row has no such column.
    fn get_if_present<T: SqlColumn>(&self, column: &str) -> Result<Option<T>, Error> {
        self.has(column).then(|| self.get(column)).transpose()
    }
}

/// A type built from one row.
pub(crate) trait FromRow: Sized {
    fn from_row(row: &impl RowReader) -> Result<Self, Error>;
}

/// A row whose columns are not read, for statements whose only answer is whether a row came back.
impl FromRow for () {
    fn from_row(_: &impl RowReader) -> Result<Self, Error> {
        Ok(())
    }
}

/// A tuple reads its columns by position, so `(A, B)` reads the first two columns.
macro_rules! tuple_rows {
    ($(($($name:ident $index:tt),+)),+ $(,)?) => {$(
        impl<$($name: SqlColumn),+> FromRow for ($($name,)+) {
            fn from_row(row: &impl RowReader) -> Result<Self, Error> {
                Ok(($(row.get_at::<$name>($index)?,)+))
            }
        }
    )+};
}

tuple_rows!(
    (A 0),
    (A 0, B 1),
    (A 0, B 1, C 2),
    (A 0, B 1, C 2, D 3),
    (A 0, B 1, C 2, D 3, E 4),
    (A 0, B 1, C 2, D 3, E 4, F 5),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10),
);

/// Implements [`FromRow`] for a struct whose fields are named after the columns they read, as
/// the result set of the plan that fills it names them. A field marked `[if_present]` is an
/// `Option` that stays `None` when the row lacks its column; one marked `[flatten]` is itself
/// read from the whole row; one marked `[column = "name"]` reads a column named otherwise, such
/// as a Rust keyword.
macro_rules! from_row {
    ($row:ident { $($field:ident $([$how:ident $(= $column:literal)?])?),+ $(,)? }) => {
        impl $crate::db::FromRow for $row {
            fn from_row(row: &impl $crate::db::RowReader) -> Result<Self, $crate::Error> {
                Ok(Self {
                    $($field: $crate::db::from_row!(@read row, $field $(, $how $(, $column)?)?),)+
                })
            }
        }
    };
    (@read $row:ident, $field:ident, column, $column:literal) => {
        $crate::db::RowReader::get($row, $column)?
    };
    (@read $row:ident, $field:ident) => {
        $crate::db::RowReader::get($row, stringify!($field))?
    };
    (@read $row:ident, $field:ident, if_present) => {
        $crate::db::RowReader::get_if_present::<Option<_>>($row, stringify!($field))?.flatten()
    };
    (@read $row:ident, $field:ident, flatten) => {
        $crate::db::FromRow::from_row($row)?
    };
}

pub(crate) use from_row;

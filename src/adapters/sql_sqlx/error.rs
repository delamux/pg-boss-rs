//! Telling one driver error from another, so the rest of the crate never looks inside one.

use sqlx::{Error as SqlError, error::BoxDynError, postgres::PgDatabaseError};

/// The error the server reported, if the driver error is one.
fn reported(error: &SqlError) -> Option<&PgDatabaseError> {
    error
        .as_database_error()
        .and_then(|database| database.try_downcast_ref::<PgDatabaseError>())
}

/// The SQLSTATE of an error the server reported.
pub(crate) fn sql_state(error: &SqlError) -> Option<&str> {
    reported(error).map(PgDatabaseError::code)
}

/// The constraint an error the server reported names, such as a violated foreign key.
pub(crate) fn constraint(error: &SqlError) -> Option<&str> {
    reported(error).and_then(PgDatabaseError::constraint)
}

/// The primary message of an error the server reported.
pub(crate) fn message(error: &SqlError) -> Option<&str> {
    reported(error).map(PgDatabaseError::message)
}

/// Whether the driver lost its connection or could not get one: the socket failed, the pool
/// timed out or was closed, or the connection's background worker died.
pub(crate) fn is_connection(error: &SqlError) -> bool {
    matches!(
        error,
        SqlError::Io(_) | SqlError::PoolTimedOut | SqlError::PoolClosed | SqlError::WorkerCrashed
    )
}

/// A value read from the database that the crate does not understand.
pub(crate) fn decode_error(cause: impl Into<BoxDynError>) -> SqlError {
    SqlError::Decode(cause.into())
}

//! The SQL adapter: runs the crate's [`Statement`](crate::db::Statement)s on Postgres through
//! `sqlx`. Everything the crate needs from a driver goes through here: executing statements and
//! reading their rows, transactions and advisory-lock scripts, the LISTEN/NOTIFY connection,
//! building the pool, and telling one driver error from another.
//!
//! A few `sqlx` types are part of the public API (`PgBoss::pool`, `PgBoss::on`,
//! `SchemaAdmin::new`, `JobTransaction`, `Error::Database`); they are re-exported from here so
//! the rest of the crate names them without naming `sqlx`.

mod error;
mod executor;
mod listener;
mod pool;
mod types;

/// Which driver the pool comes from, recorded in the instance table instead of connection details.
pub(crate) const DRIVER: &str = "sqlx";

pub(crate) use error::{constraint, decode_error, is_connection, message, sql_state};
pub(crate) use executor::{
    Arguments, Decodable, Encodable, acquire, begin, commit, execute_script, rolled_back,
};
pub(crate) use listener::ListenConnection;
#[cfg(test)]
pub(crate) use pool::connect;
pub(crate) use pool::{close, connect_lazy, pool_stats};
pub(crate) use sqlx::{Error, PgConnection, PgPool, Postgres, Transaction, postgres::PgRow as Row};

//! Building the pool from a connection string, and reading its size.

use sqlx::{
    PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};

use crate::Error;

/// A pool that opens its connections on first use. `max_connections` defaults to the driver's
/// own limit, 10.
pub(crate) fn connect_lazy(
    url: &str,
    application_name: &str,
    max_connections: Option<u32>,
) -> Result<PgPool, Error> {
    let options = url
        .parse::<PgConnectOptions>()?
        .application_name(application_name);
    Ok(max_connections
        .into_iter()
        .fold(
            PgPoolOptions::new(),
            PgPoolOptions::max_connections,
        )
        .connect_lazy_with(options))
}

/// Closes the pool, waiting for its connections to be returned.
pub(crate) async fn close(pool: &PgPool) {
    pool.close().await;
}

/// How many connections a pool may hold, holds, and holds idle.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PoolStats {
    pub(crate) max: u32,
    pub(crate) size: u32,
    pub(crate) idle: usize,
}

pub(crate) fn pool_stats(pool: &PgPool) -> PoolStats {
    PoolStats {
        max: pool.options().get_max_connections(),
        size: pool.size(),
        idle: pool.num_idle(),
    }
}

/// A pool of at most `max_connections` that connects before it returns, for tests that need a
/// database of their own.
#[cfg(test)]
pub(crate) async fn connect(url: &str, max_connections: u32) -> Result<PgPool, Error> {
    Ok(PgPoolOptions::new()
        .max_connections(max_connections)
        .connect(url)
        .await?)
}

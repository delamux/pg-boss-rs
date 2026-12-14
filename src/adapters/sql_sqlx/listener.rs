//! The LISTEN/NOTIFY connection.

use sqlx::{PgPool, postgres::PgListener};

use crate::{Error, db::Listener};

/// A connection of its own, outside the pool, that receives notifications. It reconnects by
/// itself and listens again on the channels it listened on.
#[derive(Debug)]
pub(crate) struct ListenConnection(pub(super) PgListener);

impl Listener for ListenConnection {
    async fn connect(pool: &PgPool) -> Result<Self, Error> {
        Ok(Self(
            PgListener::connect_with(pool).await?,
        ))
    }

    async fn listen(&mut self, channel: &str) -> Result<(), Error> {
        Ok(self.0.listen(channel).await?)
    }

    async fn recv(&mut self) -> Result<Option<String>, Error> {
        Ok(self
            .0
            .try_recv()
            .await?
            .map(|notification| notification.payload().to_string()))
    }
}

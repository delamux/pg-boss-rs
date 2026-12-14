use thiserror::Error;

/// Every error this crate returns.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum Error {
    /// The queue name is empty or has characters other than `[A-Za-z0-9_.-/]`.
    #[error(
        "invalid queue name '{0}': it can only contain alphanumeric characters, underscores, hyphens, periods, or forward slashes"
    )]
    InvalidQueueName(String),

    /// The schema name is not a lower-case bare Postgres identifier of at most 50 bytes.
    #[error(
        "invalid schema name '{0}': it must be a lower-case bare identifier ([a-z_][a-z0-9_]*) of at most 50 bytes"
    )]
    InvalidSchemaName(String),

    /// A job state read from the database is not one this crate knows.
    #[error("unknown job state '{0}'")]
    UnknownJobState(String),

    /// A queue policy read from the database or given by the caller is not one this crate knows.
    #[error("unknown queue policy '{0}'")]
    UnknownQueuePolicy(String),

    /// An option is out of its allowed range.
    #[error("invalid option {option}: {rule}")]
    InvalidOption {
        /// Option name.
        option: &'static str,
        /// Rule it breaks.
        rule: &'static str,
    },

    /// The queue does not exist.
    #[error("queue {0} does not exist")]
    QueueNotFound(String),

    /// The queue cannot be deleted while another queue or job uses it as dead letter queue.
    #[error(
        "queue {queue} was not deleted: {referrer_kind} {referrer} uses it as its dead letter queue"
    )]
    QueueInUse {
        /// Queue that was not deleted.
        queue: String,
        /// Queue that refers to it.
        referrer: String,
        /// Whether a `queue` or a `job` refers to it.
        referrer_kind: String,
    },

    /// pg-boss is not installed in the schema, but in one whose name differs only in case.
    #[error(
        "pg-boss is not installed in schema {schema}, but is installed in {variants:?}, which differs only in case. \
         PostgreSQL folds unquoted names to lower case and stores quoted names verbatim, so these are different \
         schemas. To install a new schema beside it anyway, use allow_schema_case_variant(true)"
    )]
    SchemaCaseVariant {
        /// The schema this client uses.
        schema: String,
        /// The schemas holding an install.
        variants: Vec<String>,
    },

    /// The client was built with `migrate(false)` and the schema it needs is not installed.
    #[error("schema version {expected} is required, found {installed:?}")]
    SchemaNotInstalled {
        /// Version found in the database, if any.
        installed: Option<i32>,
        /// Version this crate needs.
        expected: i32,
    },

    /// Publishing to an event failed for some of its subscribed queues.
    #[error("publish to {event} failed for {} queue(s): {failures:?}", failures.len())]
    PublishFailed {
        /// The event.
        event: String,
        /// Each queue that failed, with its error.
        failures: Vec<(String, String)>,
    },

    /// A flow breaks one of the rules a flow must follow.
    #[error("invalid flow: {0}")]
    InvalidFlow(String),

    /// A cron expression could not be parsed.
    #[error("invalid cron expression: {0:?}")]
    InvalidCron(String),

    /// A timezone is not an IANA timezone name.
    #[error("invalid timezone: {0}")]
    InvalidTimezone(String),

    /// The client was stopped, so it does not start new workers.
    #[error("workers are disabled: pg-boss is stopped")]
    Stopped,

    /// The builder was given neither a connection string nor a pool.
    #[error("a connection string or a pool is required")]
    MissingConnection,

    /// The installed schema version cannot be migrated to the version this crate needs.
    #[error("cannot migrate schema version {installed} to {expected}")]
    UnsupportedSchemaVersion {
        /// Version found in the database.
        installed: i32,
        /// Version this crate installs.
        expected: i32,
    },

    /// The reference schema the drift check compares against could not be built.
    #[error("schema drift check failed: {0}")]
    DriftCheck(&'static str),

    /// The LISTEN/NOTIFY listener stopped receiving: its heartbeat timed out, or the session
    /// no longer listens on the channel. The listener reconnects.
    #[error("LISTEN/NOTIFY {0}")]
    ListenerLost(&'static str),

    /// The database driver failed.
    #[error(transparent)]
    Database(#[from] sqlx::Error),

    /// A typed payload or output did not convert to or from JSON.
    #[error("invalid job payload: {0}")]
    Payload(serde_json::Error),
}

/// SQLSTATEs that say the server dropped the connection: admin_shutdown, crash_shutdown,
/// cannot_connect_now. Class 08 (connection_exception) is matched by prefix.
const CONNECTION_SQLSTATES: [&str; 3] = ["57P01", "57P02", "57P03"];
const CONNECTION_EXCEPTION_CLASS: &str = "08";

impl Error {
    /// Whether the error is a configuration pg-boss refuses, which fails the same way every time
    /// and so is not worth another start attempt.
    pub fn is_configuration(&self) -> bool {
        matches!(
            self,
            Self::InvalidOption { .. }
                | Self::InvalidSchemaName(_)
                | Self::InvalidQueueName(_)
                | Self::MissingConnection
                | Self::UnsupportedSchemaVersion { .. }
        )
    }

    /// Whether the error says the connection went away, so the statement can run again on
    /// another connection.
    pub fn is_connection(&self) -> bool {
        match self {
            Self::Database(
                sqlx::Error::Io(_)
                | sqlx::Error::PoolTimedOut
                | sqlx::Error::PoolClosed
                | sqlx::Error::WorkerCrashed,
            ) => true,
            Self::Database(sqlx::Error::Database(error)) => error.code().is_some_and(|code| {
                CONNECTION_SQLSTATES.contains(&code.as_ref())
                    || code.starts_with(CONNECTION_EXCEPTION_CLASS)
            }),
            _ => false,
        }
    }
}

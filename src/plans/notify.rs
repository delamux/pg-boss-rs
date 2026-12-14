use crate::domain::{QueueName, SchemaName};

pub(crate) fn channel(schema: &SchemaName) -> String {
    format!("('pgboss_' || left(encode(sha224('{schema}'::bytea), 'hex'), 24))")
}

pub(crate) fn channel_name(schema: &SchemaName) -> String {
    format!("SELECT {}", channel(schema))
}

pub(crate) fn notify_queue(schema: &SchemaName, name: &QueueName) -> String {
    format!(
        "SELECT pg_notify({}, '{name}')",
        channel(schema)
    )
}

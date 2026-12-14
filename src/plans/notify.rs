use crate::domain::{QueueName, SchemaName};

pub(crate) fn channel(schema: &SchemaName) -> String {
    format!("('pgboss_' || left(encode(sha224('{schema}'::bytea), 'hex'), 24))")
}

pub(crate) fn channel_name(schema: &SchemaName) -> String {
    format!("SELECT {}", channel(schema))
}

/// How far ahead a deferred job still gets a NOTIFY, so workers can schedule its wake-up.
const NOTIFY_DEFERRED_CUTOFF: &str = "interval '30 seconds'";

/// The NOTIFY payload for a set of rows: the bare queue name when one can run now, or
/// `name|<delay ms>` for the earliest `start_after`.
pub(crate) fn notify_payload(schema: &SchemaName, queue: &str, start_after: &str) -> String {
    format!(
        "CASE
          WHEN bool_or({start_after} <= {schema}.job_now()) THEN {queue}
          ELSE {queue} || '|' || CEIL(EXTRACT(EPOCH FROM (MIN({start_after}) - {schema}.job_now())) * 1000)::bigint
        END"
    )
}

/// True for a set of rows when one can run now or is due within the cutoff; null over no rows,
/// which sends nothing.
pub(crate) fn notify_due(schema: &SchemaName, start_after: &str) -> String {
    format!("bool_or({start_after} <= {schema}.job_now() + {NOTIFY_DEFERRED_CUTOFF})")
}

pub(crate) fn notify_queue(schema: &SchemaName, name: &QueueName) -> String {
    format!(
        "SELECT pg_notify({}, '{name}')",
        channel(schema)
    )
}

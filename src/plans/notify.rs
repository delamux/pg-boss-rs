use crate::domain::{QueueName, SchemaName};

pub(crate) fn channel(schema: &SchemaName) -> String {
    format!(
        "('pgboss_' || left(encode(sha224('{}'::bytea), 'hex'), 24))",
        schema.as_str()
    )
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

#[cfg(test)]
mod tests {
    use super::*;

    fn hashed_text(raw: &str) -> String {
        let sql = channel(&SchemaName::try_from(raw).unwrap());
        let start = sql.find("sha224('").unwrap() + "sha224('".len();
        sql[start..start + sql[start..].find('\'').unwrap()].to_string()
    }

    #[test]
    fn the_channel_hashes_the_configured_text_like_pg_boss() {
        assert_eq!(hashed_text("pgboss"), "pgboss");
        assert_eq!(hashed_text("\"pgboss\""), "pgboss");
        assert_eq!(hashed_text("MySchema"), "MySchema");
        assert_eq!(
            hashed_text("\"My Schema\""),
            "\"My Schema\""
        );
    }
}

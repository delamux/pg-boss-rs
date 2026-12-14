//! SQL for vacuum health: the job tables' garbage, the MVCC horizon, and the stats backoff.

use super::{
    job_table::{BASE_JOB_TABLE, COMMON_JOB_TABLE},
    sql::literal,
};
use crate::domain::{SchemaName, XminSource};

/// Share of `autovacuum_naptime` the stats aggregate may pin the horizon before the backoff engages.
const MONITOR_PIN_BUDGET_RATIO: f64 = 0.1;
/// Ceiling on the duration-proportional half of the backoff.
const MONITOR_BACKOFF_MAX_SECONDS: u32 = 600;
/// Absolute ceiling, for a naptime tuned into the hours.
const MONITOR_BACKOFF_CAP_SECONDS: u32 = 3600;

/// Dead-tuple accounting of the job tables with the autovacuum settings each is measured against,
/// per-table reloptions winning over the cluster settings: `name, live, dead, last vacuum (epoch
/// ms), vacuum age (s), threshold, scale factor, autovacuum enabled`.
pub(crate) fn job_table_garbage(schema: &SchemaName) -> String {
    let namespace = literal(schema.resolved());
    format!(
        "SELECT t.relname::text,
      s.n_live_tup,
      s.n_dead_tup,
      (extract(epoch from GREATEST(s.last_autovacuum, s.last_vacuum)) * 1000)::float8,
      extract(epoch from (now() - GREATEST(s.last_autovacuum, s.last_vacuum)))::int8,
      coalesce((SELECT option_value::int8 FROM pg_options_to_table(t.reloptions)
                 WHERE option_name = 'autovacuum_vacuum_threshold'),
               current_setting('autovacuum_vacuum_threshold')::int8),
      coalesce((SELECT option_value::float8 FROM pg_options_to_table(t.reloptions)
                 WHERE option_name = 'autovacuum_vacuum_scale_factor'),
               current_setting('autovacuum_vacuum_scale_factor')::float8),
      coalesce((SELECT option_value::boolean FROM pg_options_to_table(t.reloptions)
                 WHERE option_name = 'autovacuum_enabled'), true)
    FROM pg_catalog.pg_class t
    JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
    JOIN pg_catalog.pg_stat_user_tables s ON s.relid = t.oid
    WHERE n.nspname = {namespace}
      AND t.relkind = 'r'
      AND t.relname IN (SELECT table_name FROM {schema}.queue UNION SELECT '{BASE_JOB_TABLE}' UNION SELECT '{COMMON_JOB_TABLE}')"
    )
}

/// The age of the oldest holder each source reports. Backends are restricted to transactions
/// already open when the failed vacuum ran.
fn source_query(source: XminSource) -> &'static str {
    match source {
        XminSource::Backends => {
            "SELECT max(age(backend_xmin))::int8 FROM pg_catalog.pg_stat_activity WHERE backend_xmin IS NOT NULL AND (xact_start IS NULL OR xact_start < $1)"
        }
        XminSource::Slots => {
            "SELECT max(age(xmin))::int8 FROM pg_catalog.pg_replication_slots WHERE xmin IS NOT NULL"
        }
        XminSource::SlotsCatalog => {
            "SELECT max(age(catalog_xmin))::int8 FROM pg_catalog.pg_replication_slots WHERE catalog_xmin IS NOT NULL"
        }
        XminSource::Standbys => {
            "SELECT max(age(backend_xmin))::int8 FROM pg_catalog.pg_stat_replication WHERE backend_xmin IS NOT NULL"
        }
        XminSource::Prepared => {
            "SELECT max(age(transaction))::int8 FROM pg_catalog.pg_prepared_xacts"
        }
    }
}

/// How far behind the horizon is per source, in transactions, plus `oldestTransactionSeconds`; with
/// backends among the sources, also the oldest holding backend's identity (never its query text),
/// how many backends this role cannot time, and this connection's application name. Binds the
/// failed vacuum's time as $1 only when backends are asked for.
pub(crate) fn xmin_horizon(sources: &[XminSource]) -> String {
    let columns: Vec<String> = sources
        .iter()
        .map(|source| {
            format!(
                "({}) AS \"{}\"",
                source_query(*source),
                source.as_str()
            )
        })
        .collect();
    let identity = match sources.contains(&XminSource::Backends) {
        true => {
            ",
      (SELECT to_jsonb(h) FROM (
        SELECT
          pid,
          application_name                              AS \"applicationName\",
          usename::text                                 AS \"userName\",
          state,
          age(backend_xmin)                             AS age,
          extract(epoch from (now() - xact_start))::int AS \"xactSeconds\"
        FROM pg_catalog.pg_stat_activity
        WHERE backend_xmin IS NOT NULL
          AND (xact_start IS NULL OR xact_start < $1)
          AND pid <> pg_backend_pid()
        ORDER BY age(backend_xmin) DESC, xact_start NULLS LAST
        LIMIT 1
      ) h) AS \"backendHolder\",
      (SELECT count(*)::int8 FROM pg_catalog.pg_stat_activity
        WHERE backend_xmin IS NOT NULL AND xact_start IS NULL
          AND pid <> pg_backend_pid()) AS \"opaqueBackends\",
      current_setting('application_name') AS \"selfApplicationName\""
        }
        false => "",
    };
    format!(
        "SELECT
      {},
      (SELECT max(extract(epoch from (now() - xact_start)))::int8
         FROM pg_catalog.pg_stat_activity
        WHERE backend_xmin IS NOT NULL AND xact_start IS NOT NULL) AS \"oldestTransactionSeconds\"{identity}",
        columns.join(",\n      ")
    )
}

/// Defers the next stats aggregate when the last one ($1 seconds) pinned the horizon for more than
/// its share of `autovacuum_naptime`. The deadline only moves outward. Returns `naptime, backoff
/// seconds remaining, backoff until` only when the backoff engaged.
pub(crate) fn set_monitor_backoff(schema: &SchemaName) -> String {
    format!(
        "WITH budget AS (
      SELECT naptime,
        LEAST(GREATEST(2 * naptime, LEAST($1::float8, {MONITOR_BACKOFF_MAX_SECONDS})), {MONITOR_BACKOFF_CAP_SECONDS}) AS backoff
      FROM (SELECT EXTRACT(EPOCH FROM current_setting('autovacuum_naptime')::interval)::float8 AS naptime) n
    )
    UPDATE {schema}.version v
    SET monitor_backoff_on = GREATEST(
      COALESCE(v.monitor_backoff_on, {schema}.job_now()),
      {schema}.job_now() + make_interval(secs => b.backoff)
    )
    FROM budget b
    WHERE $1::float8 > {MONITOR_PIN_BUDGET_RATIO} * b.naptime
    RETURNING b.naptime,
      EXTRACT(EPOCH FROM (v.monitor_backoff_on - {schema}.job_now()))::float8,
      v.monitor_backoff_on"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_horizon_binds_the_vacuum_time_only_for_backends() {
        let all = xmin_horizon(&XminSource::ALL);
        assert!(
            all.contains("$1")
                && all.contains("\"backendHolder\"")
                && all.contains("\"slotsCatalog\"")
        );
        let slots = xmin_horizon(&[XminSource::Slots]);
        assert!(!slots.contains("$1") && !slots.contains("backendHolder"));
    }

    #[test]
    fn garbage_is_read_from_the_schema_job_tables() {
        let schema = SchemaName::try_from("vac").unwrap();
        let sql = job_table_garbage(&schema);
        assert!(sql.contains("n.nspname = E'vac'") && sql.contains("FROM vac.queue"));
    }

    #[test]
    fn the_backoff_engages_past_a_tenth_of_the_naptime() {
        let sql = set_monitor_backoff(&SchemaName::try_from("vac").unwrap());
        assert!(sql.contains("$1::float8 > 0.1 * b.naptime"));
        assert!(sql.contains("UPDATE vac.version"));
    }
}

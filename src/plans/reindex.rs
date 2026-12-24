//! Job-index bloat detection and rebuild statements. Detection reads only pg_class and pg_stats, so
//! it needs no extension: a bloated index and a healthy one differ by orders of magnitude there.

use super::{
    job_table::{BASE_JOB_TABLE, COMMON_JOB_TABLE},
    sql::literal,
};
use crate::domain::{SchemaName, StubOwner};

/// The job tables in scope: `$1` when given, otherwise every queue's table plus the two shared ones,
/// which keep their indexes (and their bloat) even with no queue left.
fn job_table_scope(schema: &SchemaName) -> String {
    format!(
        "CASE WHEN $1::text[] IS NULL
        THEN t.relname IN (SELECT table_name FROM {schema}.queue UNION SELECT '{BASE_JOB_TABLE}' UNION SELECT '{COMMON_JOB_TABLE}')
        ELSE t.relname = ANY($1::text[]) END"
    )
}

/// `name, table, pages, entries, bytes, owned` of leaf indexes on the job tables.
fn index_columns() -> &'static str {
    "i.relname, t.relname, i.relpages, floor(i.reltuples)::float8, pg_relation_size(i.oid),
      pg_has_role(current_user, i.relowner, 'USAGE')"
}

fn leaf_indexes_from() -> &'static str {
    "FROM pg_class i
    JOIN pg_index x ON x.indexrelid = i.oid
    JOIN pg_class t ON t.oid = x.indrelid
    JOIN pg_namespace n ON n.oid = i.relnamespace"
}

/// `$1` table scope, `$2` min pages, `$3` max entries per page, `$4` min size ratio. Valid leaf job
/// indexes that are sparse and several times larger than their live entries need, largest first.
/// A never-analyzed index (reltuples -1) means "unknown", so it is skipped.
pub(crate) fn bloated_indexes(schema: &SchemaName) -> String {
    let namespace = literal(schema.resolved());
    format!(
        "SELECT {columns}
    {from}
    LEFT JOIN LATERAL (
      SELECT COALESCE(sum(COALESCE(ts.avg_width, xs.avg_width, 0)), 0) AS key_width
      FROM unnest(x.indkey::int2[]) WITH ORDINALITY AS k(attnum, pos)
      LEFT JOIN pg_attribute a ON a.attrelid = x.indrelid AND a.attnum = k.attnum
      LEFT JOIN pg_stats ts ON ts.schemaname = n.nspname AND ts.tablename = t.relname AND ts.attname = a.attname
      LEFT JOIN pg_attribute ia ON ia.attrelid = i.oid AND ia.attnum = k.pos::int2
      LEFT JOIN pg_stats xs ON xs.schemaname = n.nspname AND xs.tablename = i.relname AND xs.attname = ia.attname
    ) w ON true
    WHERE n.nspname = {namespace}
      AND i.relkind = 'i'
      AND x.indisvalid
      AND {scope}
      AND i.relpages > $2::int
      AND i.reltuples >= 0
      AND i.reltuples / GREATEST(i.relpages, 1) < $3::float8
      AND i.relpages > $4::float8 * GREATEST(ceil((i.reltuples * (w.key_width + 20)) / 8192.0), 1)
    ORDER BY pg_relation_size(i.oid) DESC",
        columns = index_columns(),
        from = leaf_indexes_from(),
        scope = job_table_scope(schema),
    )
}

/// `$1` table scope. Every valid leaf job index, largest first: the targets of a forced pass.
pub(crate) fn job_indexes(schema: &SchemaName) -> String {
    let namespace = literal(schema.resolved());
    format!(
        "SELECT {columns}
    {from}
    WHERE n.nspname = {namespace}
      AND i.relkind = 'i'
      AND x.indisvalid
      AND {scope}
    ORDER BY pg_relation_size(i.oid) DESC",
        columns = index_columns(),
        from = leaf_indexes_from(),
        scope = job_table_scope(schema),
    )
}

/// `$1` table scope. Invalid `*_ccnew` stubs an interrupted REINDEX CONCURRENTLY left behind, on
/// tables no build is running on. `any_owner` keeps the ones this role cannot drop, for a command
/// list an operator may run as another role.
pub(crate) fn reindex_leftovers(schema: &SchemaName, owner: StubOwner) -> String {
    let namespace = literal(schema.resolved());
    let owner = match owner {
        StubOwner::AnyRole => "",
        StubOwner::CurrentRole => "AND pg_has_role(current_user, i.relowner, 'USAGE')",
    };
    format!(
        "SELECT i.relname
    {from}
    WHERE n.nspname = {namespace}
      AND i.relkind = 'i'
      AND NOT x.indisvalid
      AND i.relname ~ '_ccnew[0-9]*$'
      AND {scope}
      {owner}
      AND NOT EXISTS (SELECT 1 FROM pg_stat_progress_create_index p WHERE p.relid = x.indrelid)",
        from = leaf_indexes_from(),
        scope = job_table_scope(schema),
    )
}

/// `$1` interval seconds. Claims the reindex window; no row when another instance holds it.
pub(crate) fn claim_reindex(schema: &SchemaName) -> String {
    format!(
        "UPDATE {schema}.version
    SET reindex_on = {schema}.job_now()
    WHERE EXTRACT(EPOCH FROM ({schema}.job_now() - COALESCE(reindex_on, {schema}.job_now() - interval '1 week'))) >= $1::float8
    RETURNING 1"
    )
}

/// Index names come from the catalog and may need quoting.
fn quote_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Rebuilds one index without blocking writes. Runs outside any transaction.
pub(crate) fn reindex_index(schema: &SchemaName, name: &str) -> String {
    format!(
        "REINDEX INDEX CONCURRENTLY {schema}.{}",
        quote_identifier(name)
    )
}

/// Drops one index without blocking writes. Runs outside any transaction.
pub(crate) fn drop_index_concurrently(schema: &SchemaName, name: &str) -> String {
    format!(
        "DROP INDEX CONCURRENTLY IF EXISTS {schema}.{}",
        quote_identifier(name)
    )
}

/// The statements an operator runs by hand: every stale stub dropped first, then the rebuilds.
/// Nothing when there is nothing to rebuild.
pub(crate) fn reindex_commands<'a>(
    schema: &SchemaName,
    targets: impl IntoIterator<Item = &'a str>,
    leftovers: &[String],
) -> Vec<String> {
    let rebuilds: Vec<String> = targets
        .into_iter()
        .map(|name| reindex_index(schema, name))
        .collect();
    if rebuilds.is_empty() {
        return Vec::new();
    }
    leftovers
        .iter()
        .map(|name| drop_index_concurrently(schema, name))
        .chain(rebuilds)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn leftovers_of_the_current_role_check_its_membership() {
        let schema = SchemaName::try_from("pgboss").unwrap();
        let mine = reindex_leftovers(&schema, StubOwner::CurrentRole);
        let all = reindex_leftovers(&schema, StubOwner::AnyRole);
        assert!(mine.contains("pg_has_role(current_user"));
        assert!(!all.contains("pg_has_role"));
    }

    #[test]
    fn drops_leftovers_before_rebuilding_and_quotes_names() {
        let schema = SchemaName::default();
        let commands = reindex_commands(
            &schema,
            ["job_i1", "we\"ird"],
            &["job_i1_ccnew".to_string()],
        );
        assert_eq!(
            commands,
            vec![
                "DROP INDEX CONCURRENTLY IF EXISTS pgboss.\"job_i1_ccnew\"",
                "REINDEX INDEX CONCURRENTLY pgboss.\"job_i1\"",
                "REINDEX INDEX CONCURRENTLY pgboss.\"we\"\"ird\"",
            ]
        );
    }

    #[test]
    fn no_targets_means_no_commands() {
        assert!(
            reindex_commands(
                &SchemaName::default(),
                [],
                &["x_ccnew".to_string()]
            )
            .is_empty()
        );
    }
}

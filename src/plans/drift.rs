//! Catalog reads for the schema drift check. Every query takes the schema name as `$1`.

use super::sql::{BAM_COMPLETED, BAM_REJECTED, literal};
use crate::domain::{QueueName, QueuePolicy, SchemaName};

/// Daily `queue_stats` partitions come and go with the calendar, so they are left out of both sides.
fn managed_relation(alias: &str) -> String {
    format!(
        "NOT EXISTS (
        SELECT 1 FROM pg_inherits ih
        JOIN pg_class parent ON parent.oid = ih.inhparent
        WHERE ih.inhrelid = {alias}.oid AND parent.relname = 'queue_stats'
      )"
    )
}

/// Ordinary and partitioned tables.
pub(crate) fn tables() -> String {
    format!(
        "SELECT c.relname
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = $1 AND c.relkind IN ('r', 'p') AND {}",
        managed_relation("c")
    )
}

/// `table, column, type, not null, default` for every live column.
pub(crate) fn columns() -> String {
    format!(
        "SELECT c.relname, a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull,
      pg_get_expr(d.adbin, d.adrelid)
    FROM pg_attribute a
    JOIN pg_class c ON c.oid = a.attrelid
    JOIN pg_namespace n ON n.oid = c.relnamespace
    LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
    WHERE n.nspname = $1 AND a.attnum > 0 AND NOT a.attisdropped AND c.relkind IN ('r', 'p') AND {}",
        managed_relation("c")
    )
}

/// `name, table, definition, valid, constraint backed` for every index.
pub(crate) fn indexes() -> String {
    format!(
        "SELECT i.relname, t.relname, pg_get_indexdef(x.indexrelid), x.indisvalid,
      EXISTS (SELECT 1 FROM pg_constraint con WHERE con.conindid = x.indexrelid)
    FROM pg_index x
    JOIN pg_class i ON i.oid = x.indexrelid
    JOIN pg_class t ON t.oid = x.indrelid
    JOIN pg_namespace n ON n.oid = i.relnamespace
    WHERE n.nspname = $1 AND {}",
        managed_relation("t")
    )
}

/// `table, definition` for every constraint but the NOT NULL ones columns already report.
pub(crate) fn constraints() -> String {
    format!(
        "SELECT c.relname, pg_get_constraintdef(con.oid)
    FROM pg_constraint con
    JOIN pg_class c ON c.oid = con.conrelid
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = $1 AND con.contype <> 'n' AND {}",
        managed_relation("c")
    )
}

/// `name(argument types), definition` for every function.
pub(crate) fn functions() -> String {
    "SELECT p.proname || '(' || pg_get_function_identity_arguments(p.oid) || ')', pg_get_functiondef(p.oid)
    FROM pg_proc p
    JOIN pg_namespace n ON n.oid = p.pronamespace
    WHERE n.nspname = $1 AND p.prokind = 'f'"
        .to_string()
}

/// `partition, parent bound` for every attached partition.
pub(crate) fn partitions() -> String {
    format!(
        "SELECT child.relname, parent.relname || ' ' || COALESCE(pg_get_expr(child.relpartbound, child.oid), '')
    FROM pg_inherits ih
    JOIN pg_class parent ON parent.oid = ih.inhparent
    JOIN pg_class child ON child.oid = ih.inhrelid
    JOIN pg_namespace n ON n.oid = parent.relnamespace
    WHERE n.nspname = $1 AND child.relkind IN ('r', 'p') AND {}",
        managed_relation("child")
    )
}

/// The job state labels, in order.
pub(crate) fn job_states(name: &str) -> String {
    format!(
        "SELECT e.enumlabel::text
    FROM pg_enum e
    JOIN pg_type t ON t.oid = e.enumtypid
    JOIN pg_namespace n ON n.oid = t.typnamespace
    WHERE n.nspname = $1 AND t.typname = {}
    ORDER BY e.enumsortorder",
        literal(name)
    )
}

/// `name, policy, partition` of every queue, so the reference install builds the same tables.
pub(crate) fn queues(schema: &SchemaName) -> String {
    format!("SELECT name, policy, partition FROM {schema}.queue ORDER BY name")
}

/// Creates a queue in the reference schema with the shape-defining options only.
pub(crate) fn reference_queue(
    schema: &SchemaName,
    name: &QueueName,
    policy: QueuePolicy,
    partition: bool,
) -> String {
    format!(
        "SELECT {schema}.create_queue({}, jsonb_build_object('policy', {}, 'partition', {partition}))",
        literal(name.as_str()),
        literal(policy.as_str())
    )
}

/// Commands an async (BAM) build has not finished.
pub(crate) fn incomplete_bam_commands(schema: &SchemaName) -> String {
    format!(
        "SELECT command FROM {schema}.bam WHERE status NOT IN ({BAM_COMPLETED}, {BAM_REJECTED})"
    )
}

/// The index a `CREATE [UNIQUE] INDEX [CONCURRENTLY] [IF NOT EXISTS] name` command builds.
pub(crate) fn command_index_name(command: &str) -> Option<String> {
    let words: Vec<&str> = command.split_whitespace().collect();
    let keyword = |position: usize, expected: &str| {
        words
            .get(position)
            .is_some_and(|word| word.eq_ignore_ascii_case(expected))
    };
    let skip_if =
        |position: usize, expected: &str| position + usize::from(keyword(position, expected));
    let index_keyword = keyword(0, "CREATE").then(|| skip_if(1, "UNIQUE"))?;
    let after_index =
        keyword(index_keyword, "INDEX").then(|| skip_if(index_keyword + 1, "CONCURRENTLY"))?;
    let name_position = match keyword(after_index, "IF")
        && keyword(after_index + 1, "NOT")
        && keyword(after_index + 2, "EXISTS")
    {
        true => after_index + 3,
        false => after_index,
    };
    words
        .get(name_position)
        .and_then(|word| word.split('(').next())
        .map(|name| name.trim_matches('"').to_string())
        .filter(|name| !name.is_empty() && !name.eq_ignore_ascii_case("ON"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_index_a_bam_command_builds() {
        let name = |command: &str| command_index_name(command);
        assert_eq!(
            name("CREATE INDEX CONCURRENTLY job_i1 ON s.job (name)").as_deref(),
            Some("job_i1")
        );
        assert_eq!(
            name("create unique index if not exists \"job_i5\" ON s.job (name)").as_deref(),
            Some("job_i5")
        );
        assert_eq!(
            name("CREATE INDEX ON s.job (name)"),
            None
        );
        assert_eq!(
            name("ALTER TABLE s.job ADD COLUMN x int"),
            None
        );
    }
}

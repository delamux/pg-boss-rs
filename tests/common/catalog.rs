//! The catalog of a schema, as comparable text, for conformance tests against upstream.

use std::collections::BTreeSet;

use sqlx::PgPool;

/// Stands in for the schema name, so two schemas' catalogs compare equal.
pub const PLACEHOLDER: &str = "<schema>";

pub const CATALOG_QUERIES: [(&str, &str); 7] = [
    (
        "column",
        "SELECT c.relname || '.' || a.attname || ' ' || format_type(a.atttypid, a.atttypmod)
                || CASE WHEN a.attnotnull THEN ' not null' ELSE '' END
                || COALESCE(' default ' || pg_get_expr(d.adbin, d.adrelid), '')
         FROM pg_attribute a
         JOIN pg_class c ON c.oid = a.attrelid
         JOIN pg_namespace n ON n.oid = c.relnamespace
         LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
         WHERE n.nspname = $1 AND a.attnum > 0 AND NOT a.attisdropped AND c.relkind IN ('r', 'p')",
    ),
    (
        "index",
        "SELECT tablename || ' ' || indexdef FROM pg_indexes WHERE schemaname = $1",
    ),
    (
        "constraint",
        "SELECT c.relname || ' ' || con.conname || ' ' || pg_get_constraintdef(con.oid)
         FROM pg_constraint con
         JOIN pg_class c ON c.oid = con.conrelid
         JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = $1",
    ),
    (
        "enum",
        "SELECT t.typname || ' ' || string_agg(e.enumlabel, ',' ORDER BY e.enumsortorder)
         FROM pg_enum e
         JOIN pg_type t ON t.oid = e.enumtypid
         JOIN pg_namespace n ON n.oid = t.typnamespace
         WHERE n.nspname = $1
         GROUP BY t.typname",
    ),
    (
        "function",
        "SELECT p.proname || '(' || pg_get_function_arguments(p.oid) || ') ' || pg_get_function_result(p.oid)
                || ' ' || l.lanname || ' ' || p.provolatile::text
         FROM pg_proc p
         JOIN pg_namespace n ON n.oid = p.pronamespace
         JOIN pg_language l ON l.oid = p.prolang
         WHERE n.nspname = $1",
    ),
    (
        // Bodies compared by their tokens: whitespace is all two builders may differ in.
        "function body",
        "SELECT p.proname || ' ' || regexp_replace(regexp_replace(btrim(p.prosrc), '\\s+', ' ', 'g'), ' ?([(),;]) ?', '\\1', 'g')
         FROM pg_proc p
         JOIN pg_namespace n ON n.oid = p.pronamespace
         WHERE n.nspname = $1",
    ),
    (
        "partition",
        "SELECT parent.relname || ' <- ' || child.relname || COALESCE(' ' || pg_get_expr(child.relpartbound, child.oid), '')
         FROM pg_inherits i
         JOIN pg_class parent ON parent.oid = i.inhparent
         JOIN pg_class child ON child.oid = i.inhrelid
         JOIN pg_namespace n ON n.oid = parent.relnamespace
         WHERE n.nspname = $1",
    ),
];

pub async fn catalog(pool: &PgPool, schema: &str) -> BTreeSet<String> {
    let mut entries = BTreeSet::new();
    for (kind, query) in CATALOG_QUERIES {
        let rows: Vec<Option<String>> = sqlx::query_scalar(query)
            .bind(schema)
            .fetch_all(pool)
            .await
            .unwrap();
        entries.extend(rows.into_iter().flatten().map(|row| {
            format!(
                "{kind}: {}",
                row.replace(schema, PLACEHOLDER)
            )
        }));
    }
    entries
}

pub fn assert_same<T: Ord + std::fmt::Debug>(upstream: &BTreeSet<T>, ours: &BTreeSet<T>) {
    let missing: Vec<_> = upstream.difference(ours).collect();
    let extra: Vec<_> = ours.difference(upstream).collect();
    assert!(
        missing.is_empty() && extra.is_empty(),
        "differ from upstream\nmissing in rust: {missing:#?}\nextra in rust: {extra:#?}"
    );
}

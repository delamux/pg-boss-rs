mod common;

use std::collections::BTreeSet;

use pg_boss::{PgBoss, SchemaSetup};
use sqlx::{AssertSqlSafe, PgPool};

const UPSTREAM_SCHEMA: &str = "pgboss_upstream";
const RUST_SCHEMA: &str = "pgboss_conformance";
const UPSTREAM_INSTALL: &str = include_str!("fixtures/upstream_install_v49.sql");
const PLACEHOLDER: &str = "<schema>";

const CATALOG_QUERIES: [(&str, &str); 6] = [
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
        "partition",
        "SELECT parent.relname || ' <- ' || child.relname || COALESCE(' ' || pg_get_expr(child.relpartbound, child.oid), '')
         FROM pg_inherits i
         JOIN pg_class parent ON parent.oid = i.inhparent
         JOIN pg_class child ON child.oid = i.inhrelid
         JOIN pg_namespace n ON n.oid = parent.relnamespace
         WHERE n.nspname = $1",
    ),
];

async fn catalog(pool: &PgPool, schema: &str) -> BTreeSet<String> {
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

fn assert_same_catalog(upstream: &BTreeSet<String>, ours: &BTreeSet<String>) {
    let missing: Vec<_> = upstream.difference(ours).collect();
    let extra: Vec<_> = ours.difference(upstream).collect();
    assert!(
        missing.is_empty() && extra.is_empty(),
        "catalogs differ\nmissing in rust: {missing:#?}\nextra in rust: {extra:#?}"
    );
}

async fn install_both(pool: &PgPool) {
    common::drop_schema(pool, UPSTREAM_SCHEMA).await;
    common::drop_schema(pool, RUST_SCHEMA).await;
    common::execute(pool, UPSTREAM_INSTALL.to_string()).await;
    let boss = PgBoss::builder()
        .pool(pool.clone())
        .schema(RUST_SCHEMA)
        .build()
        .unwrap();
    assert_eq!(
        boss.start().await.unwrap(),
        SchemaSetup::Installed
    );
}

async fn create_partitioned_queues(pool: &PgPool, schema: &str) {
    for policy in [
        "standard",
        "short",
        "singleton",
        "stately",
        "exclusive",
        "key_strict_fifo",
    ] {
        let sql = format!(
            "SELECT {schema}.create_queue('q_{policy}', '{{\"policy\":\"{policy}\",\"partition\":true}}'::jsonb)"
        );
        sqlx::query(AssertSqlSafe(sql)).execute(pool).await.unwrap();
    }
}

#[tokio::test]
async fn fresh_install_matches_upstream_catalog() {
    let pool = common::pool().await;
    install_both(&pool).await;
    assert_same_catalog(
        &catalog(&pool, UPSTREAM_SCHEMA).await,
        &catalog(&pool, RUST_SCHEMA).await,
    );
    create_partitioned_queues(&pool, UPSTREAM_SCHEMA).await;
    create_partitioned_queues(&pool, RUST_SCHEMA).await;
    assert_same_catalog(
        &catalog(&pool, UPSTREAM_SCHEMA).await,
        &catalog(&pool, RUST_SCHEMA).await,
    );
}

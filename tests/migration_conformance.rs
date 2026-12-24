//! Migrating a version 25 schema must leave the same schema and data as pg-boss's own migration,
//! and enqueue the same BAM commands.
//!
//! Fixtures, generated from a pg-boss 12.42.0 checkout (`../pg-boss`) with Node 24:
//!
//! ```sh
//! node -e "Promise.all([import('./src/plans.ts'), import('./src/migrationStore.ts')]).then(([p, m]) => {
//!   const parts = [p.create('mig_template', 49, { createSchema: true })];
//!   for (let v = 49; v > 25; v--) parts.push(m.rollback('mig_template', v));
//!   process.stdout.write(parts.join(';\n') + ';\n');
//! })" > tests/fixtures/upstream_v25_by_rollback.sql
//! node -e "import('./src/migrationStore.ts').then(m => process.stdout.write(m.migrate('mig_template', 25)))" \
//!   > tests/fixtures/upstream_migrate_from_v25.sql
//! ```
//!
//! The version 25 schema is pg-boss's version 49 install rolled back by pg-boss's own rollbacks.

mod common;

use common::catalog::{PLACEHOLDER, assert_same, catalog};

use pg_boss::{BamEntriesQuery, BamStatus, Error, PgBoss, SchemaSetup};
use sqlx::{AssertSqlSafe, PgPool};

const TEMPLATE_SCHEMA: &str = "mig_template";
const UPSTREAM_V25: &str = include_str!("fixtures/upstream_v25_by_rollback.sql");
const UPSTREAM_MIGRATE: &str = include_str!("fixtures/upstream_migrate_from_v25.sql");
const OLDEST_MIGRATABLE: i32 = 25;
const LATEST: i32 = 49;

/// What the test stores at version 25: queues of the policies 25 knows, one partitioned, jobs in
/// both, and schedules whose kind and time zone version 41 fills in.
fn seed(schema: &str) -> String {
    format!(
        "SELECT {schema}.create_queue('mig_plain', '{{\"policy\":\"standard\"}}'::jsonb);
         SELECT {schema}.create_queue('mig_part', '{{\"policy\":\"stately\",\"partition\":true}}'::jsonb);
         INSERT INTO {schema}.job (id, name, data, singleton_key)
           VALUES ('00000000-0000-0000-0000-000000000001', 'mig_plain', '{{\"n\":1}}', NULL),
                  ('00000000-0000-0000-0000-000000000002', 'mig_part', '{{\"n\":2}}', 'k');
         INSERT INTO {schema}.schedule (name, key, cron, timezone)
           VALUES ('mig_plain', '', '0 * * * *', NULL),
                  ('mig_plain', 'rule', 'FREQ=DAILY;BYHOUR=9', 'Europe/Madrid');"
    )
}

async fn at_version_25(pool: &PgPool, schema: &str) {
    common::drop_schema(pool, schema).await;
    common::execute(
        pool,
        UPSTREAM_V25.replace(TEMPLATE_SCHEMA, schema),
    )
    .await;
    common::execute(pool, seed(schema)).await;
    assert_eq!(
        version(pool, schema).await,
        OLDEST_MIGRATABLE
    );
}

async fn version(pool: &PgPool, schema: &str) -> i32 {
    sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT version::int FROM {schema}.version"
    )))
    .fetch_one(pool)
    .await
    .unwrap()
}

fn boss(pool: &PgPool, schema: &str) -> PgBoss {
    PgBoss::builder()
        .pool(pool.clone())
        .schema(schema)
        .supervise(false)
        .schedule(false)
        .listen_notify(false)
        .bam(false)
        .build()
        .unwrap()
}

/// The BAM commands a migration enqueued, in the order they are run.
async fn bam_commands(
    pool: &PgPool,
    schema: &str,
) -> Vec<(
    String,
    i32,
    String,
    Option<String>,
    String,
    String,
)> {
    sqlx::query_as(AssertSqlSafe(format!(
        "SELECT name, version, status, queue, table_name, command FROM {schema}.bam ORDER BY version, created_on"
    )))
    .fetch_all(pool)
    .await
    .unwrap()
    .into_iter()
    .map(|(name, version, status, queue, table, command): (String, i32, String, Option<String>, String, String)| {
        (name, version, status, queue, table, command.replace(schema, PLACEHOLDER))
    })
    .collect()
}

/// Runs every enqueued BAM command in order, as pg-boss's runner would.
async fn run_bam_commands(pool: &PgPool, schema: &str) {
    let commands: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT command FROM {schema}.bam ORDER BY version, created_on"
    )))
    .fetch_all(pool)
    .await
    .unwrap();
    for command in commands {
        common::execute(pool, command).await;
    }
}

async fn data(pool: &PgPool, schema: &str) -> Vec<String> {
    let queries = [
        format!(
            "SELECT id::text || ' ' || name || ' ' || state::text || ' ' || data::text || ' ' || COALESCE(singleton_key, '-') || ' ' || blocked::text FROM {schema}.job ORDER BY id"
        ),
        format!(
            "SELECT name || ' ' || policy || ' ' || partition::text || ' ' || table_name || ' ' || notify::text || ' ' || COALESCE(monitor_claim_on::text, '-') FROM {schema}.queue ORDER BY name"
        ),
        format!(
            "SELECT name || ' ' || key || ' ' || kind || ' ' || timezone FROM {schema}.schedule ORDER BY name, key"
        ),
    ];
    let mut rows = Vec::new();
    for query in queries {
        let found: Vec<String> = sqlx::query_scalar(AssertSqlSafe(query))
            .fetch_all(pool)
            .await
            .unwrap();
        rows.extend(found);
    }
    rows
}

#[tokio::test]
async fn migrating_from_25_matches_upstream_schema_data_and_bam_commands() {
    let pool = common::pool().await;
    let (upstream, rust) = ("mig_upstream", "mig_rust");
    at_version_25(&pool, upstream).await;
    at_version_25(&pool, rust).await;

    common::execute(
        &pool,
        UPSTREAM_MIGRATE.replace(TEMPLATE_SCHEMA, upstream),
    )
    .await;
    let boss = boss(&pool, rust);
    assert_eq!(
        boss.start().await.unwrap(),
        SchemaSetup::Migrated {
            from: OLDEST_MIGRATABLE
        }
    );
    assert_eq!(version(&pool, rust).await, LATEST);

    let enqueued = bam_commands(&pool, rust).await;
    assert_eq!(
        bam_commands(&pool, upstream).await,
        enqueued
    );
    assert!(
        enqueued
            .iter()
            .any(|(_, _, _, queue, _, _)| queue.as_deref() == Some("mig_part"))
    );

    run_bam_commands(&pool, upstream).await;
    run_bam_commands(&pool, rust).await;
    assert_same(
        &catalog(&pool, upstream).await,
        &catalog(&pool, rust).await,
    );

    let migrated = data(&pool, rust).await;
    assert_eq!(data(&pool, upstream).await, migrated);
    assert!(
        migrated
            .iter()
            .any(|row| row.ends_with("mig_plain  cron UTC"))
    );
    assert!(
        migrated
            .iter()
            .any(|row| row.ends_with("mig_plain rule rrule Europe/Madrid"))
    );
}

#[tokio::test]
async fn the_migrated_schema_is_listed_by_the_bam_reads() {
    let pool = common::pool().await;
    let schema = "mig_bam_reads";
    at_version_25(&pool, schema).await;
    let boss = boss(&pool, schema);
    boss.start().await.unwrap();

    let entries = boss.bam_entries(BamEntriesQuery::default()).await.unwrap();
    assert!(!entries.is_empty());
    assert!(
        entries
            .iter()
            .all(|entry| entry.status == BamStatus::Pending)
    );
    assert!(
        entries
            .windows(2)
            .all(|pair| pair[0].version <= pair[1].version)
    );

    let first = boss
        .bam_entries(BamEntriesQuery::new(None, Some(1)).unwrap())
        .await
        .unwrap();
    let rest = boss
        .bam_entries(BamEntriesQuery::new(Some(first[0].id), None).unwrap())
        .await
        .unwrap();
    assert_eq!(first.len() + rest.len(), entries.len());
    assert_eq!(rest.first(), entries.get(1));

    let summary = boss.bam_status().await.unwrap();
    assert_eq!(summary.len(), 1);
    assert_eq!(summary[0].status, BamStatus::Pending);
    assert_eq!(
        usize::try_from(summary[0].count).unwrap(),
        entries.len()
    );
}

#[tokio::test]
async fn paging_after_a_removed_entry_is_an_error() {
    let boss = common::fresh_boss("mig_bam_gone").await;
    let missing = pg_boss::BamId::nil();
    let error = boss
        .bam_entries(BamEntriesQuery::new(Some(missing), None).unwrap())
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        Error::InvalidOption {
            option: "after",
            ..
        }
    ));
}

#[tokio::test]
async fn instances_racing_to_migrate_both_start() {
    let pool = common::pool().await;
    let schema = "mig_race";
    at_version_25(&pool, schema).await;
    let (first, second) = (boss(&pool, schema), boss(&pool, schema));

    let (first, second) = tokio::join!(first.start(), second.start());

    for found in [first.unwrap(), second.unwrap()] {
        assert!(matches!(
            found,
            SchemaSetup::Migrated {
                from: OLDEST_MIGRATABLE
            } | SchemaSetup::Current
        ));
    }
    assert_eq!(version(&pool, schema).await, LATEST);
}

#[tokio::test]
async fn a_schema_older_than_25_is_refused() {
    let pool = common::pool().await;
    let schema = "mig_too_old";
    at_version_25(&pool, schema).await;
    common::execute(
        &pool,
        format!("UPDATE {schema}.version SET version = '24'"),
    )
    .await;

    let error = boss(&pool, schema).start().await.unwrap_err();

    assert!(matches!(
        error,
        Error::UnsupportedSchemaVersion {
            installed: 24,
            expected: LATEST
        }
    ));
    assert_eq!(version(&pool, schema).await, 24);
}

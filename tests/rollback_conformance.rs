//! Rolling back each schema version must leave the same schema as pg-boss's own rollback of it.
//!
//! The fixture, generated from a pg-boss 12.42.0 checkout (`../pg-boss`) with Node 24:
//!
//! ```sh
//! node -e "import('./src/migrationStore.ts').then(m => { for (let v = 49; v > 25; v--) {
//!   process.stdout.write('-- @@ rollback ' + v + '\n' + m.rollback('mig_template', v) + ';\n') } })" \
//!   > tests/fixtures/upstream_rollbacks.sql
//! ```

mod common;

use std::collections::BTreeMap;

use common::catalog::{assert_same, catalog};
use pg_boss::{
    SchemaName,
    admin::{MigrationOutcome, SchemaAdmin},
};
use sqlx::PgPool;

const UPSTREAM_INSTALL: &str = include_str!("fixtures/upstream_install_v49.sql");
const UPSTREAM_ROLLBACKS: &str = include_str!("fixtures/upstream_rollbacks.sql");
const INSTALL_SCHEMA: &str = "pgboss_upstream";
const TEMPLATE_SCHEMA: &str = "mig_template";
const SECTION: &str = "-- @@ rollback ";
const LATEST: i32 = 49;
const OLDEST: i32 = 25;

/// Each version's upstream rollback script, by the version it rolls back.
fn upstream_rollbacks() -> BTreeMap<i32, &'static str> {
    UPSTREAM_ROLLBACKS
        .split(SECTION)
        .filter(|section| !section.trim().is_empty())
        .filter_map(|section| {
            let (version, script) = section.split_once('\n')?;
            Some((version.trim().parse().ok()?, script))
        })
        .collect()
}

/// Every queue policy, and the ones version 25 already had.
const ALL_POLICIES: [&str; 6] = [
    "standard",
    "short",
    "singleton",
    "stately",
    "exclusive",
    "key_strict_fifo",
];
const V25_POLICIES: [&str; 5] = ["standard", "short", "singleton", "stately", "exclusive"];

/// A version 49 schema installed by pg-boss, with a partitioned queue of each of `policies`.
async fn installed(pool: &PgPool, schema: &str, policies: &[&str]) {
    common::drop_schema(pool, schema).await;
    common::execute(
        pool,
        UPSTREAM_INSTALL.replace(INSTALL_SCHEMA, schema),
    )
    .await;
    let queues = policies
        .iter()
        .map(|policy| {
            format!(
                "SELECT {schema}.create_queue('rb_{policy}', '{{\"policy\":\"{policy}\",\"partition\":true}}'::jsonb);"
            )
        })
        .collect::<String>();
    common::execute(pool, queues).await;
}

#[tokio::test]
async fn each_rollback_matches_upstream_down_to_the_oldest_version() {
    let pool = common::pool().await;
    let (upstream, rust) = ("cli_rb_upstream", "cli_rb_rust");
    installed(&pool, upstream, &ALL_POLICIES).await;
    installed(&pool, rust, &ALL_POLICIES).await;
    let admin = SchemaAdmin::new(
        pool.clone(),
        SchemaName::try_from(rust).unwrap(),
    );
    let scripts = upstream_rollbacks();
    assert_eq!(
        scripts.len(),
        usize::try_from(LATEST - OLDEST).unwrap()
    );

    for version in (OLDEST + 1..=LATEST).rev() {
        common::execute(
            &pool,
            scripts[&version].replace(TEMPLATE_SCHEMA, upstream),
        )
        .await;
        admin.rollback(version).await.unwrap();
        assert_eq!(
            admin.installed_version().await.unwrap(),
            Some(version - 1)
        );
        assert_same(
            &catalog(&pool, upstream).await,
            &catalog(&pool, rust).await,
        );
    }
    assert!(admin.rollback(OLDEST).await.is_err());
}

#[tokio::test]
async fn a_rolled_back_schema_migrates_back_to_the_latest_install() {
    let pool = common::pool().await;
    let (reference, rust) = ("cli_rb_reference", "cli_rb_round_trip");
    // Only queues a version 25 schema can hold: version 28 builds the key_strict_fifo objects on
    // job_common alone, upstream as here.
    installed(&pool, reference, &V25_POLICIES).await;
    installed(&pool, rust, &V25_POLICIES).await;
    let admin = SchemaAdmin::new(
        pool.clone(),
        SchemaName::try_from(rust).unwrap(),
    );
    for version in (OLDEST + 1..=LATEST).rev() {
        admin.rollback(version).await.unwrap();
    }

    assert_eq!(
        admin.migrate(OLDEST).await.unwrap(),
        MigrationOutcome::Complete
    );
    assert_eq!(
        admin.installed_version().await.unwrap(),
        Some(LATEST)
    );
    assert_same(
        &catalog(&pool, reference).await,
        &catalog(&pool, rust).await,
    );
}

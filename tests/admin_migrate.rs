//! `SchemaAdmin::migrate` commits the migration, then runs each index build on its own, and says
//! which builds are left when one fails.

mod common;

use pg_boss::{
    SchemaName,
    admin::{MigrationOutcome, SchemaAdmin},
};

const SOURCE_ROOT_INDEX: i32 = 43;
// From version 43 on, the common table gets the indexes i12 to i18.
const PENDING_BUILDS_FROM_V43: usize = 7;

async fn admin_at(schema: &str, version: i32) -> SchemaAdmin {
    let pool = common::pool().await;
    common::drop_schema(&pool, schema).await;
    let admin = SchemaAdmin::new(
        pool,
        SchemaName::try_from(schema).unwrap(),
    );
    admin.create().await.unwrap();
    let latest = admin.installed_version().await.unwrap().unwrap();
    for step in (version + 1..=latest).rev() {
        admin.rollback(step).await.unwrap();
    }
    admin
}

#[tokio::test]
async fn a_migration_whose_builds_all_run_is_complete() {
    let admin = admin_at(
        "admin_migrate_complete",
        SOURCE_ROOT_INDEX - 1,
    )
    .await;

    let outcome = admin.migrate(SOURCE_ROOT_INDEX - 1).await.unwrap();

    assert_eq!(outcome, MigrationOutcome::Complete);
}

#[tokio::test]
async fn a_failed_build_leaves_it_and_the_rest_pending_after_the_migration_commits() {
    let schema = "admin_migrate_pending";
    let admin = admin_at(schema, SOURCE_ROOT_INDEX - 1).await;
    let pool = common::pool().await;
    // An event trigger is database-wide: it only refuses this schema's concurrent builds, so
    // tests running beside this one build their indexes as usual.
    common::execute(
        &pool,
        format!(
            "CREATE OR REPLACE FUNCTION public.refuse_{schema}() RETURNS event_trigger AS $$
             BEGIN
               IF current_query() ILIKE '%CONCURRENTLY%{schema}.%' THEN
                 RAISE EXCEPTION 'build refused';
               END IF;
             END $$ LANGUAGE plpgsql;
             DROP EVENT TRIGGER IF EXISTS refuse_{schema};
             CREATE EVENT TRIGGER refuse_{schema} ON ddl_command_start
               WHEN TAG IN ('CREATE INDEX') EXECUTE FUNCTION public.refuse_{schema}();"
        ),
    )
    .await;

    let outcome = admin.migrate(SOURCE_ROOT_INDEX - 1).await;
    common::execute(
        &pool,
        format!("DROP EVENT TRIGGER refuse_{schema}; DROP FUNCTION public.refuse_{schema}();"),
    )
    .await;

    let MigrationOutcome::BuildsPending(failed) = outcome.unwrap() else {
        panic!("the refused build must be pending");
    };
    assert!(
        failed.error.contains("build refused"),
        "{}",
        failed.error
    );
    assert!(
        failed.remaining[0].contains("job_common_i12"),
        "{:?}",
        failed.remaining
    );
    assert_eq!(
        failed.remaining.len(),
        PENDING_BUILDS_FROM_V43
    );
    assert_eq!(
        admin.installed_version().await.unwrap(),
        Some(pg_boss::admin::LATEST_VERSION)
    );
}

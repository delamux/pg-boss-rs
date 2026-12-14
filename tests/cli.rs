//! The `pg-boss` command line, run as a process against the test database.

mod common;

use std::process::{Command, Output};

const ENVIRONMENT: [&str; 8] = [
    "PGBOSS_DATABASE_URL",
    "PGBOSS_HOST",
    "PGBOSS_PORT",
    "PGBOSS_DATABASE",
    "PGBOSS_USER",
    "PGBOSS_PASSWORD",
    "PGBOSS_SCHEMA",
    "PGBOSS_BACKEND",
];

/// Runs the binary in an empty directory, so no config file is picked up, with no pg-boss
/// environment beyond `env`.
fn pg_boss(arguments: &[&str], env: &[(&str, &str)]) -> Output {
    let dir = std::env::temp_dir().join("pg-boss-cli-tests");
    std::fs::create_dir_all(&dir).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_pg-boss"));
    command.args(arguments).current_dir(dir);
    ENVIRONMENT.iter().for_each(|name| {
        command.env_remove(name);
    });
    env.iter().for_each(|(name, value)| {
        command.env(name, value);
    });
    command.output().unwrap()
}

/// Runs a command against `schema` on the test database.
fn against(schema: &str, arguments: &[&str]) -> Output {
    let url = common::database_url();
    let mut all = arguments.to_vec();
    all.extend(["--connection-string", url.as_str(), "--schema", schema]);
    pg_boss(&all, &[])
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[test]
fn help_and_mistakes() {
    let help = pg_boss(&[], &[]);
    assert!(help.status.success());
    assert!(stdout(&help).contains("Usage: pg-boss <command> [options]"));

    let unknown = pg_boss(&["dance"], &[]);
    assert_eq!(unknown.status.code(), Some(1));
    assert!(stderr(&unknown).contains("Unknown command: dance"));

    let plan = pg_boss(&["plans", "nope"], &[]);
    assert_eq!(plan.status.code(), Some(1));
    assert!(stderr(&plan).contains("Available: create, migrate, rollback, uninstall"));

    let unconnected = pg_boss(&["version"], &[]);
    assert_eq!(unconnected.status.code(), Some(1));
    assert!(stderr(&unconnected).contains("Error: No database connection configured."));

    let backend = pg_boss(&["version", "--backend", "pglite"], &[]);
    assert_eq!(backend.status.code(), Some(1));
    assert!(stderr(&backend).contains("pglite backend is in-process"));
}

#[test]
fn plans_print_without_a_connection() {
    let create = pg_boss(
        &["plans", "create", "-s", "cli_plans"],
        &[],
    );
    assert!(create.status.success());
    assert!(stdout(&create).contains("CREATE SCHEMA IF NOT EXISTS cli_plans"));

    let migrate = pg_boss(
        &["plans"],
        &[("PGBOSS_SCHEMA", "cli_plans_env")],
    );
    let printed = stdout(&migrate);
    assert!(migrate.status.success());
    assert!(printed.contains("-- note: no database connection provided"));
    assert!(printed.contains("UPDATE cli_plans_env.version SET version = '49'"));
    assert!(printed.contains("CREATE INDEX CONCURRENTLY IF NOT EXISTS job_common_i18"));

    let rollback = pg_boss(&["plans", "rollback"], &[]);
    assert!(stdout(&rollback).contains("-- SQL to rollback pg-boss from version 49 to 48:"));

    let uninstall = pg_boss(
        &["plans", "uninstall", "--schema=cli_plans"],
        &[],
    );
    assert!(stdout(&uninstall).contains("DROP TYPE IF EXISTS cli_plans.job_state;"));
}

#[tokio::test]
async fn create_rollback_and_migrate_back() {
    let schema = "cli_lifecycle";
    common::drop_schema(&common::pool().await, schema).await;

    let created = against(schema, &["create"]);
    assert!(
        created.status.success(),
        "{}",
        stderr(&created)
    );
    assert!(
        stdout(&created)
            .contains("Successfully created pg-boss schema \"cli_lifecycle\" at version 49")
    );
    assert!(
        stdout(&against(schema, &["create"]))
            .contains("is already installed in schema \"cli_lifecycle\" at version 49")
    );
    assert!(stdout(&against(schema, &["version"])).contains("Schema is up to date"));

    let preview = against(schema, &["rollback", "--dry-run"]);
    assert!(stdout(&preview).contains("-- SQL to rollback pg-boss from version 49 to 48:"));
    assert!(stdout(&against(schema, &["version"])).contains("Current schema version: 49"));

    let rolled_back = against(schema, &["rollback"]);
    assert!(
        rolled_back.status.success(),
        "{}",
        stderr(&rolled_back)
    );
    assert!(
        stdout(&rolled_back)
            .contains("Successfully rolled back pg-boss schema \"cli_lifecycle\" to version 48")
    );
    assert!(stdout(&against(schema, &["version"])).contains("Migrations pending: 1"));

    let pending = against(schema, &["migrate", "--dry-run"]);
    assert!(stdout(&pending).contains("-- SQL to migrate pg-boss from version 48 to 49:"));

    let migrated = against(schema, &["migrate"]);
    assert!(
        migrated.status.success(),
        "{}",
        stderr(&migrated)
    );
    assert!(
        stdout(&migrated)
            .contains("Successfully migrated pg-boss schema \"cli_lifecycle\" to version 49")
    );
    assert!(stdout(&against(schema, &["migrate"])).contains("is already at version 49"));

    let doctor = against(schema, &["doctor"]);
    assert!(
        doctor.status.success(),
        "{}{}",
        stdout(&doctor),
        stderr(&doctor)
    );
    assert!(stdout(&doctor).contains("✓ No drift detected"));
}

#[tokio::test]
async fn migrate_installs_a_missing_schema_and_doctor_finds_drift() {
    let schema = "cli_doctor";
    let pool = common::pool().await;
    common::drop_schema(&pool, schema).await;

    let doctor = against(schema, &["doctor"]);
    assert_eq!(doctor.status.code(), Some(1));
    assert!(stdout(&doctor).contains("pg-boss is not installed in schema \"cli_doctor\""));

    let installed = against(schema, &["migrate"]);
    assert!(
        stdout(&installed).contains("pg-boss is not installed. Creating schema \"cli_doctor\"...")
    );

    common::execute(
        &pool,
        format!("DROP INDEX {schema}.job_common_i4"),
    )
    .await;
    let drifted = against(schema, &["doctor"]);
    assert_eq!(drifted.status.code(), Some(1));
    assert!(stdout(&drifted).contains("MISSING (expected but absent) (1):"));
    assert!(stdout(&drifted).contains("✗ Schema drift detected"));

    let reindex = against(
        schema,
        &["reindex", "--force", "--dry-run"],
    );
    assert!(
        reindex.status.success(),
        "{}",
        stderr(&reindex)
    );
    assert!(stdout(&reindex).contains("-- SQL to rebuild"));
    assert!(stdout(&reindex).contains("REINDEX INDEX CONCURRENTLY"));
    assert!(
        stdout(&against(schema, &["reindex"]))
            .contains("No bloated indexes found in schema \"cli_doctor\"")
    );
}

#[tokio::test]
async fn doctor_fix_restores_an_overridden_clock() {
    let schema = "cli_clock";
    let pool = common::pool().await;
    common::drop_schema(&pool, schema).await;
    assert!(against(schema, &["create"]).status.success());
    common::execute(
        &pool,
        format!(
            "CREATE OR REPLACE FUNCTION {schema}.job_now() RETURNS timestamp with time zone AS $$ SELECT pg_catalog.now() + interval '0 seconds'; $$ LANGUAGE sql STABLE"
        ),
    )
    .await;
    assert_eq!(
        against(schema, &["doctor"]).status.code(),
        Some(1)
    );

    let fixed = against(schema, &["doctor", "--fix"]);
    assert!(
        fixed.status.success(),
        "{}",
        stdout(&fixed)
    );
    assert!(stdout(&fixed).contains("  restored."));
    assert!(stdout(&fixed).contains("✓ No drift detected"));
}

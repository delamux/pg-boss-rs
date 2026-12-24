//! `pg-boss`: install, migrate, roll back, check and repair a pg-boss schema from the shell.

mod args;
mod config;
mod report;

use std::{path::Path, process::ExitCode, str::FromStr};

use args::{ArgsError, Command, DryRun, Invocation, Plan};
use config::{ConfigError, Connection, FileConfig, Settings};
use pg_boss::{
    PgBoss, SchemaName, StubOwner,
    admin::{LATEST_VERSION, Partition, SchemaAdmin, plans},
};
use sqlx::{
    PgPool,
    postgres::{PgConnectOptions, PgPoolOptions, PgSslMode},
};

const HELP_HINT: &str = "Run \"pg-boss --help\" for available commands.";

/// A failure that ends the command with exit status 1 after printing why.
#[derive(Debug, thiserror::Error)]
enum Failure {
    #[error("Error: {0}")]
    Args(#[from] ArgsError),
    #[error("Error: {0}")]
    Config(#[from] ConfigError),
    #[error(
        "Error: No database connection configured.\nProvide connection via --connection-string, environment variables, or config file.\nRun \"pg-boss --help\" for more information."
    )]
    NoConnection,
    #[error("Error: {0}")]
    Library(#[from] pg_boss::Error),
    #[error("Error: {0}")]
    Database(#[from] sqlx::Error),
}

/// How a command ended, when it did not fail outright.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Success,
    /// It finished, but found or left a problem worth a nonzero status.
    Problem,
}

impl From<Outcome> for ExitCode {
    fn from(outcome: Outcome) -> Self {
        match outcome {
            Outcome::Success => ExitCode::SUCCESS,
            Outcome::Problem => ExitCode::FAILURE,
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let invocation = match args::parse(std::env::args().skip(1)) {
        Ok(invocation) => invocation,
        Err(error @ (ArgsError::UnknownCommand(_) | ArgsError::UnknownPlan(_))) => {
            eprintln!("{error}");
            eprintln!(
                "{}",
                match error {
                    ArgsError::UnknownPlan(_) => format!("Available: {}", Plan::AVAILABLE),
                    _ => HELP_HINT.to_string(),
                }
            );
            return ExitCode::FAILURE;
        }
        Err(error) => {
            eprintln!("{}", Failure::from(error));
            return ExitCode::FAILURE;
        }
    };
    match run(invocation).await {
        Ok(outcome) => outcome.into(),
        Err(failure) => {
            eprintln!("{failure}");
            ExitCode::FAILURE
        }
    }
}

/// The config file and resolved settings, printing which file was read.
fn settings(invocation: &Invocation) -> Result<Settings, Failure> {
    let file = config::load_file(
        invocation.overrides.config.as_deref(),
        Path::new("."),
    )?
    .map(|(path, file)| {
        println!("Loaded config from {}", path.display());
        file
    })
    .unwrap_or_default();
    resolve(invocation, &file)
}

fn resolve(invocation: &Invocation, file: &FileConfig) -> Result<Settings, Failure> {
    let default_schema = SchemaName::default();
    Ok(config::resolve(
        &invocation.overrides,
        |name| std::env::var(name).ok(),
        file,
        default_schema.as_str(),
    )?)
}

fn schema_name(settings: &Settings) -> Result<SchemaName, Failure> {
    Ok(SchemaName::try_from(
        settings.schema.as_str(),
    )?)
}

fn connect_options(connection: &Connection, ssl: bool) -> Result<PgConnectOptions, Failure> {
    let options = match connection {
        Connection::Url(url) => PgConnectOptions::from_str(url)?,
        Connection::Parts {
            host,
            port,
            database,
            user,
            password,
        } => {
            let options = PgConnectOptions::new();
            let options = host.as_deref().map_or(options.clone(), |host| {
                options.host(host)
            });
            let options = port.map_or(options.clone(), |port| {
                options.port(port)
            });
            let options = database.as_deref().map_or(options.clone(), |database| {
                options.database(database)
            });
            let options = user.as_deref().map_or(options.clone(), |user| {
                options.username(user)
            });
            password.as_deref().map_or(options.clone(), |password| {
                options.password(password)
            })
        }
    };
    Ok(if ssl {
        options.ssl_mode(PgSslMode::Require)
    } else {
        options
    })
}

async fn connect(settings: &Settings) -> Result<PgPool, Failure> {
    let connection = settings.connection.as_ref().ok_or(Failure::NoConnection)?;
    Ok(PgPoolOptions::new()
        .max_connections(2)
        .connect_with(connect_options(
            connection,
            settings.ssl,
        )?)
        .await?)
}

async fn admin(settings: &Settings) -> Result<SchemaAdmin, Failure> {
    Ok(SchemaAdmin::new(
        connect(settings).await?,
        schema_name(settings)?,
    ))
}

fn not_installed(schema: &SchemaName) {
    println!("pg-boss is not installed in schema \"{schema}\"");
}

async fn run(invocation: Invocation) -> Result<Outcome, Failure> {
    match invocation.command {
        Command::Help => {
            print!("{}", help());
            Ok(Outcome::Success)
        }
        Command::Plans(plan) => print_plan(&invocation, plan).await,
        command => {
            let settings = settings(&invocation)?;
            match command {
                Command::Version => version(&settings).await,
                Command::Create(dry_run) => create(&settings, dry_run).await,
                Command::Migrate(dry_run) => migrate(&settings, dry_run).await,
                Command::Rollback(dry_run) => rollback(&settings, dry_run).await,
                Command::Doctor { fix } => doctor(&settings, fix).await,
                Command::Reindex { dry_run, force } => reindex(&settings, dry_run, force).await,
                Command::Help | Command::Plans(_) => unreachable!("handled above"),
            }
        }
    }
}

async fn version(settings: &Settings) -> Result<Outcome, Failure> {
    let admin = admin(settings).await?;
    match admin.installed_version().await? {
        None => not_installed(admin.schema()),
        Some(version) => {
            println!("Current schema version: {version}");
            println!("Latest schema version: {LATEST_VERSION}");
            if version < LATEST_VERSION {
                println!(
                    "Migrations pending: {}",
                    LATEST_VERSION - version
                )
            } else {
                println!("Schema is up to date")
            }
        }
    }
    Ok(Outcome::Success)
}

async fn create(settings: &Settings, DryRun(dry_run): DryRun) -> Result<Outcome, Failure> {
    let schema = schema_name(settings)?;
    if dry_run {
        println!("-- SQL to create pg-boss schema:");
        println!("{}", plans::create(&schema));
        return Ok(Outcome::Success);
    }
    let admin = admin(settings).await?;
    match admin.installed_version().await? {
        Some(version) => {
            println!("pg-boss is already installed in schema \"{schema}\" at version {version}")
        }
        None => install(&admin).await?,
    }
    Ok(Outcome::Success)
}

async fn install(admin: &SchemaAdmin) -> Result<(), Failure> {
    let schema = admin.schema();
    println!("Creating pg-boss schema \"{schema}\"...");
    admin.create().await?;
    println!("Successfully created pg-boss schema \"{schema}\" at version {LATEST_VERSION}");
    Ok(())
}

async fn migrate(settings: &Settings, DryRun(dry_run): DryRun) -> Result<Outcome, Failure> {
    let schema = schema_name(settings)?;
    if dry_run {
        // Best effort: without a reachable database, print the whole chain for job_common only.
        let (installed, partitions) = match admin(settings).await {
            Ok(admin) => (
                admin.installed_version().await.ok().flatten(),
                admin.partitions().await,
            ),
            Err(_) => (None, Vec::new()),
        };
        if let Some(version) = installed.filter(|version| *version >= LATEST_VERSION) {
            println!(
                "-- pg-boss schema \"{schema}\" is already at version {version} (latest: {LATEST_VERSION}); nothing to migrate."
            );
            return Ok(Outcome::Success);
        }
        let from = installed.unwrap_or_else(plans::oldest_migratable);
        let script = plans::migrate(&schema, from, &partitions).ok_or(
            pg_boss::Error::UnsupportedSchemaVersion {
                installed: from,
                expected: LATEST_VERSION,
            },
        )?;
        println!("-- SQL to migrate pg-boss from version {from} to {LATEST_VERSION}:");
        println!("{script}");
        return Ok(Outcome::Success);
    }

    let admin = admin(settings).await?;
    let version = match admin.installed_version().await? {
        None => {
            println!("pg-boss is not installed. Creating schema \"{schema}\"...");
            admin.create().await?;
            println!(
                "Successfully created pg-boss schema \"{schema}\" at version {LATEST_VERSION}"
            );
            return Ok(Outcome::Success);
        }
        Some(version) if version >= LATEST_VERSION => {
            println!(
                "pg-boss schema \"{schema}\" is already at version {version} (latest: {LATEST_VERSION})"
            );
            return Ok(Outcome::Success);
        }
        Some(version) => version,
    };
    println!("Migrating pg-boss schema \"{schema}\" from version {version} to {LATEST_VERSION}...");
    match admin.migrate(version).await? {
        Ok(()) => {
            println!(
                "Successfully migrated pg-boss schema \"{schema}\" to version {LATEST_VERSION}"
            );
            Ok(Outcome::Success)
        }
        Err(failed) => {
            eprintln!(
                "pg-boss schema \"{schema}\" is at version {LATEST_VERSION}, but a background migration command failed: {}",
                failed.error
            );
            eprintln!(
                "If the failed command was an index build, drop any invalid index it left. Then run these statements one at a time:\n"
            );
            eprintln!(
                "{}",
                failed
                    .remaining
                    .iter()
                    .map(|statement| format!("{statement};"))
                    .collect::<Vec<_>>()
                    .join("\n\n")
            );
            Ok(Outcome::Problem)
        }
    }
}

async fn rollback(settings: &Settings, DryRun(dry_run): DryRun) -> Result<Outcome, Failure> {
    let admin = admin(settings).await?;
    let schema = admin.schema().clone();
    let Some(version) = admin.installed_version().await? else {
        not_installed(&schema);
        return Ok(Outcome::Success);
    };
    let Some(script) = plans::rollback(&schema, version) else {
        println!("Cannot rollback: already at minimum version");
        return Ok(Outcome::Success);
    };
    let previous = version - 1;
    if dry_run {
        println!("-- SQL to rollback pg-boss from version {version} to {previous}:");
        println!("{script}");
        return Ok(Outcome::Success);
    }
    println!("Rolling back pg-boss schema \"{schema}\" from version {version} to {previous}...");
    admin.rollback(version).await?;
    println!("Successfully rolled back pg-boss schema \"{schema}\" to version {previous}");
    Ok(Outcome::Success)
}

/// A client that runs nothing in the background, only used to read the schema.
fn reader(admin: &SchemaAdmin, pool: PgPool) -> Result<PgBoss, Failure> {
    Ok(PgBoss::builder()
        .pool(pool)
        .schema(admin.schema().as_str())
        .migrate(false)
        .supervise(false)
        .schedule(false)
        .listen_notify(false)
        .register_instance(false)
        .build()?)
}

async fn doctor(settings: &Settings, fix: bool) -> Result<Outcome, Failure> {
    let pool = connect(settings).await?;
    let admin = SchemaAdmin::new(pool.clone(), schema_name(settings)?);
    let schema = admin.schema().clone();
    let Some(version) = admin.installed_version().await? else {
        not_installed(&schema);
        return Ok(Outcome::Problem);
    };
    println!("Schema \"{schema}\" version {version} (latest: {LATEST_VERSION})");
    if version < LATEST_VERSION {
        println!(
            "⚠ Migrations pending: {}. Run \"pg-boss migrate\" before trusting drift results",
            LATEST_VERSION - version
        );
    }

    let boss = reader(&admin, pool)?;
    let mut drift = boss.detect_schema_drift().await?;
    if fix {
        if admin.clock_overridden().await? {
            println!(
                "\njob_now() carries a test clock override, left behind by a test run that was"
            );
            println!(
                "killed before releasing its clock. Restoring it, so make sure no instance is"
            );
            println!("holding a live test clock against this schema.");
            admin.restore_clock().await?;
            println!("  restored.");
            drift = boss.detect_schema_drift().await?;
        } else {
            println!("\nNothing for --fix to repair: job_now() carries no test clock override.");
        }
    }

    // Best effort: a role without catalog visibility still gets its drift report.
    let bloat = admin.bloated_indexes().await.unwrap_or_default();
    report::notices(&drift, &bloat)
        .iter()
        .for_each(|line| println!("{line}"));
    if drift.is_ok() {
        println!("\n✓ No drift detected");
        return Ok(Outcome::Success);
    }
    report::drift(&drift)
        .iter()
        .for_each(|line| println!("{line}"));
    if admin.clock_overridden().await.unwrap_or(false) {
        report::clock_override_hint(&admin.restore_clock_statement())
            .iter()
            .for_each(|line| println!("{line}"));
    }
    println!("\n✗ Schema drift detected");
    Ok(Outcome::Problem)
}

async fn reindex(
    settings: &Settings,
    DryRun(dry_run): DryRun,
    force: bool,
) -> Result<Outcome, Failure> {
    let admin = admin(settings).await?;
    let schema = admin.schema().clone();
    if admin.installed_version().await?.is_none() {
        not_installed(&schema);
        return Ok(Outcome::Problem);
    }
    let found = if force {
        admin.job_indexes().await
    } else {
        admin.bloated_indexes().await
    };
    let indexes = match found {
        Ok(indexes) => indexes,
        Err(error) => {
            eprintln!("Could not read index statistics from schema \"{schema}\": {error}");
            eprintln!("The bloat check reads pg_class.relpages and pg_relation_size().");
            return Ok(Outcome::Problem);
        }
    };
    if indexes.is_empty() {
        if force {
            println!("No job indexes found in schema \"{schema}\"")
        } else {
            println!("No bloated indexes found in schema \"{schema}\"")
        }
        return Ok(Outcome::Success);
    }

    if dry_run {
        // Every index, ownership included: the printed SQL may be run by a role that owns them.
        let commands = admin.reindex_commands(&indexes, StubOwner::AnyRole).await?;
        println!(
            "-- SQL to rebuild {} index(es) in schema \"{schema}\":",
            indexes.len()
        );
        commands.iter().for_each(|command| println!("{command};"));
        let role = settings
            .connection
            .as_ref()
            .and_then(|connection| match connection {
                Connection::Parts { user, .. } => user.clone(),
                Connection::Url(_) => None,
            })
            .unwrap_or_else(|| "the connected role".to_string());
        indexes
            .iter()
            .filter(|index| !index.owned)
            .for_each(|index| {
                println!(
                    "-- note: \"{}\" is not owned by {role} and needs a role that can REINDEX it",
                    index.name
                )
            });
        return Ok(Outcome::Success);
    }

    indexes
        .iter()
        .for_each(|index| println!("{}", report::bloat_line(index)));
    let (targets, skipped): (Vec<_>, Vec<_>) = indexes.into_iter().partition(|index| index.owned);
    skipped.iter().for_each(|index| {
        eprintln!(
            "  ✗ {}\n    the connected role does not own this index and cannot reindex it",
            index.name
        )
    });
    if targets.is_empty() {
        return Ok(Outcome::Problem);
    }

    let commands = admin
        .reindex_commands(&targets, StubOwner::CurrentRole)
        .await?;
    println!(
        "\nRebuilding {} index(es)...",
        targets.len()
    );
    let mut failures = skipped.len();
    for command in &commands {
        match admin.execute(command).await {
            Ok(()) => println!("  ✓ {command}"),
            Err(error) => {
                failures += 1;
                eprintln!("  ✗ {command}\n    {error}");
            }
        }
    }
    match failures {
        0 => {
            println!("\n✓ Done");
            Ok(Outcome::Success)
        }
        _ => Ok(Outcome::Problem),
    }
}

async fn print_plan(invocation: &Invocation, plan: Plan) -> Result<Outcome, Failure> {
    let file = config::load_file(
        invocation.overrides.config.as_deref(),
        Path::new("."),
    )?
    .map(|(path, file)| {
        println!("Loaded config from {}", path.display());
        file
    })
    .unwrap_or_default();
    let settings = resolve(invocation, &file)?;
    let schema = schema_name(&settings)?;
    match plan {
        Plan::Create => {
            println!("-- SQL to create pg-boss schema:");
            println!("{}", plans::create(&schema));
        }
        Plan::Migrate => {
            // A connection is optional: with one, the index builds fan out to the partitions too.
            let partitions: Option<Vec<Partition>> = if settings.connection.is_some() {
                Some(match admin(&settings).await {
                    Ok(admin) => admin.partitions().await,
                    Err(_) => Vec::new(),
                })
            } else {
                None
            };
            let from = plans::oldest_migratable();
            println!("-- SQL to migrate pg-boss (from version {from} to latest):");
            if partitions.is_none() {
                println!(
                    "-- note: no database connection provided; partitioned queue tables were not enumerated."
                );
                println!(
                    "-- Run with a connection (e.g. --connection-string) to include per-partition index builds."
                );
            }
            let script = plans::migrate(
                &schema,
                from,
                &partitions.unwrap_or_default(),
            )
            .unwrap_or_default();
            println!("{script}");
        }
        Plan::Rollback => {
            println!(
                "-- SQL to rollback pg-boss from version {LATEST_VERSION} to {}:",
                LATEST_VERSION - 1
            );
            println!(
                "{}",
                plans::rollback(&schema, LATEST_VERSION).unwrap_or_default()
            );
        }
        Plan::Uninstall => {
            println!(
                "-- SQL to remove every pg-boss object from a schema it shares with other objects."
            );
            println!(
                "-- If pg-boss has the schema to itself, DROP SCHEMA {schema} CASCADE does the same."
            );
            println!("{}", plans::uninstall(&schema));
        }
    }
    Ok(Outcome::Success)
}

fn help() -> String {
    format!(
        r#"
pg-boss CLI v{version}

Usage: pg-boss <command> [options]

Commands:
  migrate     Run pending migrations (creates schema if not exists)
  create      Create the pg-boss schema (initial installation)
  version     Show current schema version
  doctor      Check for schema/index drift against the expected shape
  plans       Output SQL plans without executing
  reindex     Rebuild bloated job indexes (REINDEX INDEX CONCURRENTLY)
  rollback    Rollback the last migration

Options:
  --help, -h              Show this help message
  --config, -c <file>     Path to config file (default: pgboss.json)
  --schema, -s <name>     Schema name (default: pgboss)
  --host <host>           Database host
  --port <port>           Database port
  --database, -d <name>   Database name
  --user, -u <user>       Database user
  --password, -p <pass>   Database password
  --connection-string     Full connection string (overrides other connection options)
  --ssl                   Enable SSL connection
  --backend <profile>     Database backend: postgres (the only one this port supports)
  --dry-run               Output SQL without executing (for plans and reindex commands)
  --force                 Rebuild every job index, not just the bloated ones (reindex)
  --fix                   Restore a job_now() left overridden by a killed test clock run
                          (doctor). Only run this when no instance holds a live test clock.

Environment Variables:
  {url:<24}Full connection string
  {host:<24}Database host
  {port:<24}Database port
  {database:<24}Database name
  {user:<24}Database user
  {password:<24}Database password
  {schema:<24}Schema name (default: pgboss)
  {backend:<24}Database backend profile (default: postgres)

Config File (pgboss.json):
  {{
    "host": "localhost",
    "port": 5432,
    "database": "mydb",
    "user": "postgres",
    "password": "secret",
    "schema": "pgboss",
    "ssl": false,
    "backend": "postgres"
  }}

Examples:
  pg-boss migrate
  pg-boss migrate --schema my_schema
  pg-boss create --connection-string postgres://user:pass@localhost/db
  pg-boss plans migrate --dry-run
  pg-boss plans uninstall --schema my_schema
  pg-boss version
  PGBOSS_DATABASE_URL=postgres://localhost/mydb pg-boss migrate
"#,
        version = env!("CARGO_PKG_VERSION"),
        url = config::env::DATABASE_URL,
        host = config::env::HOST,
        port = config::env::PORT,
        database = config::env::DATABASE,
        user = config::env::USER,
        password = config::env::PASSWORD,
        schema = config::env::SCHEMA,
        backend = config::env::BACKEND,
    )
}

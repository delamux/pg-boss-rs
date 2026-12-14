//! Schema drift detection.
//!
//! The expected catalog is not a hand-kept manifest (upstream ships `schema.json`): it is built from
//! this crate's own install plan, run into a scratch schema inside a transaction that is always
//! rolled back. That reference cannot go stale against the DDL, it is rendered by the same server
//! as the live schema (so `pg_get_*def` output is canonical on both sides and needs no regex
//! normalization), and recreating the live queues in it yields the per-queue partitions and their
//! policy indexes exactly as `create_queue` builds them. Nothing of the scratch schema survives.

use std::collections::{BTreeMap, BTreeSet};

use sqlx::{Acquire, PgConnection};
use uuid::Uuid;

use crate::{
    Error, PgBoss,
    db::safe,
    domain::{
        Catalog, ColumnShape, IndexShape, JOB_STATE_ENUM, QueueName, QueuePolicy,
        SchemaDriftReport, SchemaName, compare_catalogs,
    },
    plans::{drift as plan, install},
};

const SCRATCH_PREFIX: &str = "pgboss_drift_";
const TRANSACTION_OPEN: &str = "BEGIN;";
const TRANSACTION_CLOSE: &str = "COMMIT;";

/// Compares the client's schema with a reference install of the same queues.
pub(crate) async fn detect(boss: &PgBoss) -> Result<SchemaDriftReport, Error> {
    let live_schema = boss.schema();
    let queues = live_queues(boss).await;
    let building: BTreeSet<String> = incomplete_index_builds(boss).await;

    let mut connection = boss.pool().acquire().await?;
    let live = read_catalog(&mut connection, live_schema.as_str()).await?;
    let (scratch, reference) = reference_catalog(&mut connection, &queues).await?;
    let expected = rename(
        reference,
        scratch.as_str(),
        live_schema.as_str(),
    );
    Ok(compare_catalogs(
        &expected, &live, &building,
    ))
}

/// Shape-defining settings of the live queues. A schema too broken to list them is reported
/// through its missing or drifted queue table, so a failed read yields no queues.
async fn live_queues(boss: &PgBoss) -> Vec<(QueueName, QueuePolicy, bool)> {
    let rows: Vec<(String, String, bool)> = sqlx::query_as(safe(plan::queues(boss.schema())))
        .fetch_all(boss.pool())
        .await
        .inspect_err(|error| tracing::warn!(%error, "drift check could not list queues"))
        .unwrap_or_default();
    rows.into_iter()
        .filter_map(|(name, policy, partition)| {
            let name = QueueName::try_from(name).ok()?;
            let policy = policy.parse::<QueuePolicy>().ok()?;
            Some((name, policy, partition))
        })
        .collect()
}

/// Indexes an unfinished async command is still building, so they are not reported missing.
async fn incomplete_index_builds(boss: &PgBoss) -> BTreeSet<String> {
    let commands: Vec<String> = sqlx::query_scalar(safe(plan::incomplete_bam_commands(
        boss.schema(),
    )))
    .fetch_all(boss.pool())
    .await
    .unwrap_or_default();
    commands
        .iter()
        .filter_map(|command| plan::command_index_name(command))
        .collect()
}

/// Installs a scratch schema with the live queues, reads its catalog, and rolls everything back.
async fn reference_catalog(
    connection: &mut PgConnection,
    queues: &[(QueueName, QueuePolicy, bool)],
) -> Result<(SchemaName, Catalog), Error> {
    let scratch = SchemaName::try_from(format!(
        "{SCRATCH_PREFIX}{}",
        Uuid::new_v4().simple()
    ))?;
    let script = install::install(&scratch);
    let body = without_transaction(&script).ok_or(Error::DriftCheck(
        "install plan is not a single transaction",
    ))?;
    let mut transaction = connection.begin().await?;
    sqlx::raw_sql(safe(body.to_string()))
        .execute(&mut *transaction)
        .await?;
    for (name, policy, partition) in queues {
        sqlx::raw_sql(safe(plan::reference_queue(
            &scratch, name, *policy, *partition,
        )))
        .execute(&mut *transaction)
        .await?;
    }
    let catalog = read_catalog(&mut transaction, scratch.as_str()).await?;
    transaction.rollback().await?;
    Ok((scratch, catalog))
}

/// The statements of a script built by `plans::sql::transaction`, without its BEGIN and COMMIT, so
/// they run inside a transaction the caller controls.
fn without_transaction(script: &str) -> Option<&str> {
    script
        .trim()
        .strip_prefix(TRANSACTION_OPEN)
        .and_then(|rest| rest.strip_suffix(TRANSACTION_CLOSE))
}

/// Every object of `schema` the drift check compares.
async fn read_catalog(connection: &mut PgConnection, schema: &str) -> Result<Catalog, Error> {
    let tables: Vec<(String,)> = fetch(connection, plan::tables(), schema).await?;
    let columns: Vec<(
        String,
        String,
        String,
        bool,
        Option<String>,
    )> = fetch(connection, plan::columns(), schema).await?;
    let indexes: Vec<(String, String, String, bool, bool)> =
        fetch(connection, plan::indexes(), schema).await?;
    let constraints: Vec<(String, String)> = fetch(connection, plan::constraints(), schema).await?;
    let functions: Vec<(String, String)> = fetch(connection, plan::functions(), schema).await?;
    let partitions: Vec<(String, String)> = fetch(connection, plan::partitions(), schema).await?;
    let job_states: Vec<(String,)> = fetch(
        connection,
        plan::job_states(JOB_STATE_ENUM),
        schema,
    )
    .await?;

    Ok(Catalog {
        tables: tables.into_iter().map(|(table,)| table).collect(),
        columns: columns.into_iter().fold(
            BTreeMap::new(),
            |mut by_table, (table, column, data_type, not_null, default)| {
                by_table.entry(table).or_insert_with(BTreeMap::new).insert(
                    column,
                    ColumnShape {
                        data_type,
                        not_null,
                        default,
                    },
                );
                by_table
            },
        ),
        indexes: indexes
            .into_iter()
            .map(
                |(name, table, definition, valid, constraint_backed)| {
                    (
                        name,
                        IndexShape {
                            table,
                            definition,
                            valid,
                            constraint_backed,
                        },
                    )
                },
            )
            .collect(),
        constraints: constraints.into_iter().fold(
            BTreeMap::new(),
            |mut by_table, (table, definition)| {
                by_table
                    .entry(table)
                    .or_insert_with(BTreeSet::new)
                    .insert(definition);
                by_table
            },
        ),
        functions: functions.into_iter().collect(),
        partitions: partitions.into_iter().collect(),
        job_states: job_states.into_iter().map(|(label,)| label).collect(),
    })
}

async fn fetch<T>(connection: &mut PgConnection, sql: String, schema: &str) -> Result<Vec<T>, Error>
where
    T: for<'r> sqlx::FromRow<'r, sqlx::postgres::PgRow> + Send + Unpin,
{
    sqlx::query_as::<_, T>(safe(sql))
        .bind(schema)
        .fetch_all(connection)
        .await
        .map_err(Error::from)
}

/// Rewrites every name and definition of the reference catalog for the live schema.
fn rename(catalog: Catalog, from: &str, to: &str) -> Catalog {
    let swap = |text: String| text.replace(from, to);
    Catalog {
        tables: catalog.tables,
        columns: catalog
            .columns
            .into_iter()
            .map(|(table, columns)| {
                let columns = columns
                    .into_iter()
                    .map(|(column, shape)| {
                        let shape = ColumnShape {
                            data_type: swap(shape.data_type),
                            default: shape.default.map(swap),
                            ..shape
                        };
                        (column, shape)
                    })
                    .collect();
                (table, columns)
            })
            .collect(),
        indexes: catalog
            .indexes
            .into_iter()
            .map(|(name, shape)| {
                let IndexShape {
                    table,
                    definition,
                    valid,
                    constraint_backed,
                } = shape;
                let definition = swap(definition);
                (
                    name,
                    IndexShape {
                        table,
                        definition,
                        valid,
                        constraint_backed,
                    },
                )
            })
            .collect(),
        constraints: catalog
            .constraints
            .into_iter()
            .map(|(table, definitions)| {
                (
                    table,
                    definitions.into_iter().map(swap).collect(),
                )
            })
            .collect(),
        functions: catalog
            .functions
            .into_iter()
            .map(|(name, definition)| (name, swap(definition)))
            .collect(),
        partitions: catalog.partitions,
        job_states: catalog.job_states,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_install_plan_is_one_transaction() {
        let script = install::install(&SchemaName::default());
        let body = without_transaction(&script);
        assert!(body.is_some_and(|statements| !statements.contains(TRANSACTION_CLOSE)));
    }

    #[test]
    fn scratch_names_are_valid_schema_names() {
        let name = format!(
            "{SCRATCH_PREFIX}{}",
            Uuid::new_v4().simple()
        );
        assert!(SchemaName::try_from(name).is_ok());
    }
}

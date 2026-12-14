//! The supervisor's vacuum checks: reads the catalogs, lets `domain::vacuum` decide, and warns.

use std::time::Duration;

use serde_json::{Value, json};

use crate::{
    Error, PgBoss,
    db::{Db, RowReader, Statement},
    domain::{
        Timestamp, WarningType, XminSource,
        vacuum::{
            Garbage, TableStats, XMIN_UNREADABLE_MESSAGE, XminHorizon, autovacuum_disabled_message,
            monitor_backoff_message, worst, xmin_horizon_message,
        },
    },
    plans::vacuum as plan,
};

/// Columns of the xmin horizon query besides one per source, named as `plans::vacuum` names them.
const OLDEST_TRANSACTION_SECONDS: &str = "oldestTransactionSeconds";
const BACKEND_HOLDER: &str = "backendHolder";
const OPAQUE_BACKENDS: &str = "opaqueBackends";
const SELF_APPLICATION_NAME: &str = "selfApplicationName";

type GarbageRow = (
    String,
    i64,
    i64,
    Option<f64>,
    Option<i64>,
    i64,
    f64,
    bool,
);

/// Defers the next stats refresh when this pass's aggregates ran long against the server's
/// autovacuum naptime, and says so.
pub(crate) async fn apply_monitor_backoff(boss: &PgBoss, elapsed: Duration) -> Result<(), Error> {
    if elapsed.is_zero() || !boss.settings().monitor_vacuum {
        return Ok(());
    }
    let seconds = elapsed.as_secs_f64();
    let engaged: Option<(f64, f64, Timestamp)> =
        Statement::new(plan::set_monitor_backoff(boss.schema()))
            .bind(seconds)
            .fetch_optional(&mut boss.pool())
            .await?;
    let Some((naptime, backoff, until)) = engaged else {
        return Ok(());
    };
    let data = json!({
        "elapsedSeconds": seconds,
        "naptimeSeconds": naptime,
        "backoffSeconds": backoff,
        "backoffUntil": until,
    });
    boss.raise_warning(
        WarningType::MonitorBackoff,
        &monitor_backoff_message(seconds, naptime),
        data,
    )
    .await;
    Ok(())
}

/// Warns when the job tables produce garbage nothing reclaims: autovacuum off on a growing table,
/// or a vacuum that ran and reclaimed nothing because something pins the horizon.
pub(crate) async fn check(boss: &PgBoss) -> Result<(), Error> {
    if !boss.settings().monitor_vacuum || boss.is_stopped() {
        return Ok(());
    }
    let rows: Vec<GarbageRow> = Statement::new(plan::job_table_garbage(boss.schema()))
        .fetch_all(&mut boss.pool())
        .await?;
    let tables: Vec<TableStats> = rows.into_iter().map(table_stats).collect();
    let (unvacuumed, stuck, autovacuum) = {
        let Ok(mut watch) = boss.nurse().vacuum().lock() else {
            return Ok(());
        };
        let diagnosis = watch.observe(&tables);
        let autovacuum = watch.autovacuum_warning(&diagnosis.unvacuumed).cloned();
        let stuck = match watch.xmin_warned() {
            true => Vec::new(),
            false => diagnosis.stuck,
        };
        (diagnosis.unvacuumed, stuck, autovacuum)
    };
    if let Some(table) = autovacuum {
        warn_autovacuum_disabled(boss, &table, &unvacuumed).await;
    }
    if !stuck.is_empty() && !boss.is_stopped() {
        warn_xmin_horizon(boss, &stuck).await?;
    }
    Ok(())
}

fn table_stats(
    (
        name,
        live_tuples,
        dead_tuples,
        last_vacuum,
        vacuum_age_seconds,
        threshold,
        scale_factor,
        autovacuum_enabled,
    ): GarbageRow,
) -> TableStats {
    TableStats {
        name,
        live_tuples,
        dead_tuples,
        last_vacuum,
        vacuum_age_seconds,
        threshold,
        scale_factor,
        autovacuum_enabled,
    }
}

async fn warn_autovacuum_disabled(boss: &PgBoss, table: &Garbage, unvacuumed: &[Garbage]) {
    let data = json!({
        "table": table.name,
        "tables": unvacuumed.iter().map(|table| &table.name).collect::<Vec<_>>(),
        "liveTuples": table.live_tuples,
        "deadTuples": table.dead_tuples,
        "budget": table.budget.round(),
        "vacuumAgeSeconds": table.vacuum_age_seconds,
    });
    boss.raise_warning(
        WarningType::AutovacuumDisabled,
        &autovacuum_disabled_message(table),
        data,
    )
    .await;
}

async fn warn_xmin_horizon(boss: &PgBoss, stuck: &[Garbage]) -> Result<(), Error> {
    let newest = stuck
        .iter()
        .map(|table| table.last_vacuum)
        .fold(f64::MIN, f64::max);
    let last_vacuum = Timestamp::from_unix_millis(newest as i64).unwrap_or(Timestamp::UNIX_EPOCH);
    let Some((horizon, unreadable)) = read_horizon(boss, last_vacuum).await? else {
        return Ok(());
    };
    let Some((source, age)) = horizon.holder() else {
        return Ok(());
    };
    let Some(table) = worst(stuck) else {
        return Ok(());
    };
    if let Ok(mut watch) = boss.nurse().vacuum().lock() {
        watch.mark_xmin_warned();
    }
    let backend = horizon.backend(source);
    let data = json!({
        "source": source.as_str(),
        "holder": horizon.describe(source),
        "holderClass": source.holder_class(),
        "holderPid": backend.map(|holder| holder.pid),
        "holderApplicationName": backend.and_then(|holder| holder.application_name.clone()),
        "holderUserName": backend.and_then(|holder| holder.user_name.clone()),
        "holderState": backend.and_then(|holder| holder.state.clone()),
        "holderTransactionSeconds": backend.and_then(|holder| holder.xact_seconds),
        "self": backend.map(|holder| crate::domain::vacuum::is_pgboss_holder(
            holder.application_name.as_deref(),
            horizon.self_application_name.as_deref(),
        )),
        "opaqueBackends": horizon.opaque_backends,
        "transactions": age,
        "table": table.name,
        "liveTuples": table.live_tuples,
        "deadTuples": table.dead_tuples,
        "budget": table.budget.round(),
        "vacuumAgeSeconds": table.vacuum_age_seconds,
        "tables": stuck.iter().map(|table| &table.name).collect::<Vec<_>>(),
        "oldestTransactionSeconds": horizon.oldest_transaction_seconds,
        "unreadableSources": unreadable.iter().map(|source| source.as_str()).collect::<Vec<_>>(),
    });
    let message = xmin_horizon_message(&horizon, source, age, table);
    boss.raise_warning(WarningType::XminHorizon, &message, data)
        .await;
    Ok(())
}

/// Reads the horizon from the sources this role can read, narrowing to them the first time a read
/// fails. Returns the reading with the sources it could not check.
async fn read_horizon(
    boss: &PgBoss,
    last_vacuum: Timestamp,
) -> Result<Option<(XminHorizon, Vec<XminSource>)>, Error> {
    let attempted = boss
        .nurse()
        .vacuum()
        .lock()
        .map(|watch| watch.sources())
        .unwrap_or_default();
    if attempted.is_empty() {
        return Ok(None);
    }
    match query_horizon(boss, &attempted, last_vacuum).await {
        Ok(horizon) => {
            let unreadable = XminSource::ALL
                .into_iter()
                .filter(|source| !attempted.contains(source))
                .collect();
            Ok(Some((horizon, unreadable)))
        }
        Err(error) => {
            let mut readable = Vec::new();
            for source in attempted {
                if query_horizon(boss, &[source], last_vacuum).await.is_ok() {
                    readable.push(source);
                }
            }
            let none_readable = readable.is_empty();
            if let Ok(mut watch) = boss.nurse().vacuum().lock() {
                watch.narrow_to(readable);
            }
            if none_readable {
                let data = json!({
                    "type": WarningType::XminHorizon.as_str(),
                    "instance": boss.instance_id(),
                    "error": error.to_string(),
                });
                boss.raise_warning(
                    WarningType::XminHorizon,
                    XMIN_UNREADABLE_MESSAGE,
                    data,
                )
                .await;
            }
            Ok(None)
        }
    }
}

async fn query_horizon(
    boss: &PgBoss,
    sources: &[XminSource],
    last_vacuum: Timestamp,
) -> Result<XminHorizon, Error> {
    let statement = Statement::new(plan::xmin_horizon(sources));
    let statement = match sources.contains(&XminSource::Backends) {
        true => statement.bind(last_vacuum),
        false => statement,
    };
    let row = boss.pool().fetch_row(statement).await?;
    horizon_from(&row, sources)
}

fn horizon_from(row: &impl RowReader, sources: &[XminSource]) -> Result<XminHorizon, Error> {
    let ages = sources
        .iter()
        .map(|source| {
            Ok((
                *source,
                row.get::<Option<i64>>(source.as_str())?,
            ))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    let backends = sources.contains(&XminSource::Backends);
    let optional = |column: &str| -> Result<Option<Value>, Error> {
        match backends {
            true => row.get(column),
            false => Ok(None),
        }
    };
    Ok(XminHorizon {
        ages,
        oldest_transaction_seconds: row.get(OLDEST_TRANSACTION_SECONDS)?,
        backend_holder: optional(BACKEND_HOLDER)?
            .and_then(|holder| serde_json::from_value(holder).ok()),
        opaque_backends: match backends {
            true => row.get::<Option<i64>>(OPAQUE_BACKENDS)?.unwrap_or_default(),
            false => 0,
        },
        self_application_name: match backends {
            true => row.get(SELF_APPLICATION_NAME)?,
            false => None,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{WarningsQuery, domain::WarningType};

    async fn started(schema: &str, monitor: bool) -> PgBoss {
        let url = std::env::var("PGBOSS_TEST_URL")
            .unwrap_or_else(|_| "postgres://postgres:postgres@127.0.0.1:54329/pgboss".to_string());
        let boss = PgBoss::builder()
            .connection_string(url)
            .schema(schema)
            .supervise(false)
            .schedule(false)
            .listen_notify(false)
            .persist_warnings(true)
            .monitor_vacuum(monitor)
            .build()
            .unwrap();
        boss.pool()
            .execute_raw(format!(
                "DROP SCHEMA IF EXISTS {schema} CASCADE"
            ))
            .await
            .expect("test database must be running: docker compose up -d");
        boss.start().await.unwrap();
        boss
    }

    async fn backoffs(boss: &PgBoss) -> usize {
        let query = WarningsQuery::builder()
            .kind(WarningType::MonitorBackoff)
            .build()
            .unwrap();
        boss.get_warnings(query).await.unwrap().len()
    }

    #[crate::rt::test]
    async fn a_long_aggregate_defers_the_next_stats_refresh() {
        let boss = started("vac_backoff", true).await;
        apply_monitor_backoff(&boss, Duration::from_millis(10))
            .await
            .unwrap();
        assert_eq!(backoffs(&boss).await, 0);

        apply_monitor_backoff(&boss, Duration::from_secs(100))
            .await
            .unwrap();
        assert_eq!(backoffs(&boss).await, 1);
        let deferred: bool = Statement::new("SELECT monitor_backoff_on > vac_backoff.job_now() + interval '90 seconds' FROM vac_backoff.version")
        .fetch_scalar(&mut boss.pool())
        .await
        .unwrap();
        assert!(deferred);
        boss.stop().await.unwrap();
    }

    #[crate::rt::test]
    async fn no_backoff_without_vacuum_monitoring() {
        let boss = started("vac_backoff_off", false).await;
        apply_monitor_backoff(&boss, Duration::from_secs(100))
            .await
            .unwrap();
        assert_eq!(backoffs(&boss).await, 0);
        boss.stop().await.unwrap();
    }
}

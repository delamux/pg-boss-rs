use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use sqlx::PgConnection;
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::{
    Error, PgBoss,
    claim_timer::{self, Anchor},
    db::safe,
    domain::{Queue, SuperviseOptions, WarningType},
    plans::{
        queue::reduce_retained_count,
        stats::{
            QUEUE_STATS_INSERT_LOCK, StatsPass, drop_old_queue_stats_partitions,
            ensure_queue_stats_partitions, insert_queue_stats,
        },
        supervise::{
            DELETION_BATCH_SIZE, DEPENDENCY_CLEANUP_BATCH_SIZE, DependencySide, EXPIRY_BATCH_SIZE,
            Expiry, QUEUE_CHUNK, QUEUE_STATS_LOCK, cache_queue_stats, claim_maintenance,
            claim_monitor, cleanup_dependencies, cleanup_dependencies_lock, deletion, expire_jobs,
            release_maintenance, release_monitor, retained_before, set_retained_count,
        },
        true_up::{TRUE_UP_HORIZON_SECONDS, true_up_queue_stats},
        warnings::delete_old_warnings,
    },
};

/// A counted queue: name, queued jobs, its own backlog threshold, and whether jobs committed
/// after the pass that counted their window, so its recorded throughput needs a true-up.
type Counted = (String, i32, i32, bool);

/// Opening of the backlog warning, as pg-boss words it.
const BACKLOG_MESSAGE: &str = "Warning: large queue backlog";

/// Runs a supervision pass now and then every supervise interval, until the client stops. The
/// next pass is measured from when this one's monitor and maintenance claims were stamped, not
/// from when it ended (see [`claim_timer`]). A pass still running when the next one is due (an
/// explicit one) makes the background skip, and a skipped or failed pass retries an interval
/// after it ended.
pub(crate) fn spawn(boss: PgBoss) -> JoinHandle<()> {
    let every = boss.settings().supervise_interval;
    claim_timer::spawn(
        boss,
        "supervise",
        every,
        std::time::Duration::ZERO,
        move |boss| async move { Ok(background_pass(&boss, every).await) },
    )
}

/// The timer's own pass: the only one that re-anchors it. An explicit `supervise()` stamps the
/// same claims, but may cover a single queue, and anchoring on it would starve the others.
async fn background_pass(boss: &PgBoss, every: std::time::Duration) -> Option<Anchor> {
    let _serial = boss.activity().try_supervise()?;
    let queues = boss
        .get_queues()
        .await
        .inspect_err(|error| boss.event_bus().error("supervise", error))
        .ok()?;
    let anchor = supervise_anchored(boss, &queues, every)
        .await
        .inspect_err(|error| boss.event_bus().error("supervise", error))
        .ok()
        .flatten();
    let tables = tables_of(&queues);
    let reindex = crate::nurse::configured_options(boss);
    if let Err(error) = crate::nurse::run(boss, reindex, tables.as_deref()).await {
        boss.event_bus().error("reindex", &error);
    }
    anchor
}

/// One pass over these queues: counts, expiry and deletion, for the queues that are due.
pub(crate) async fn supervise(boss: &PgBoss, queues: &[Queue]) -> Result<(), Error> {
    supervise_anchored(
        boss,
        queues,
        boss.settings().supervise_interval,
    )
    .await
    .map(drop)
}

/// A pass that returns, unless it stopped first, the anchor its claims settled on: every monitor
/// and maintenance claim stamped, before the tail, whose vacuum check and rebuilds can run long.
async fn supervise_anchored(
    boss: &PgBoss,
    queues: &[Queue],
    every: std::time::Duration,
) -> Result<Option<Anchor>, Error> {
    let _running = boss.activity().enter(crate::activity::Pass::Maintenance);
    if boss.settings().persist_queue_stats {
        let sql = ensure_queue_stats_partitions(boss.schema());
        timed(
            boss,
            &sql.clone(),
            boss.db().execute_script(sql),
        )
        .await?;
    }
    let mut stats_elapsed = std::time::Duration::ZERO;
    for (table, names) in by_table(queues) {
        for chunk in names.chunks(QUEUE_CHUNK) {
            if boss.is_stopped() {
                return Ok(None);
            }
            stats_elapsed += monitor(boss, table, chunk).await?;
            maintain(boss, table, chunk).await?;
        }
    }
    let anchor = Anchor::now(every);
    if !boss.is_stopped() {
        crate::vacuum::apply_monitor_backoff(boss, stats_elapsed).await?;
        crate::vacuum::check(boss).await?;
        maintain_observability(boss).await?;
    }
    Ok(Some(anchor))
}

/// The job tables of these queues, for a reindex scoped to them; `None` when there are none,
/// which scopes it to every job table.
fn tables_of(queues: &[Queue]) -> Option<Vec<String>> {
    let tables: Vec<String> = by_table(queues).into_keys().map(String::from).collect();
    (!tables.is_empty()).then_some(tables)
}

/// Retention of what the database keeps about pg-boss itself: warnings, queue stats and
/// instances. Every pass, so a client supervising by hand prunes too.
async fn maintain_observability(boss: &PgBoss) -> Result<(), Error> {
    let (schema, settings) = (boss.schema(), boss.settings());
    if settings.persist_warnings {
        let sql = delete_old_warnings(schema, settings.warning_retention_days);
        timed(
            boss,
            &sql,
            sqlx::query(safe(sql.clone())).execute(boss.pool()),
        )
        .await?;
    }
    if settings.persist_queue_stats {
        let sql = drop_old_queue_stats_partitions(
            schema,
            settings.queue_stat_retention_days,
        );
        timed(
            boss,
            &sql.clone(),
            boss.db().execute_script(sql),
        )
        .await?;
    }
    crate::registrar::maintain(boss).await;
    Ok(())
}

/// The counting pass this client runs: with throughput when it records queue stats.
fn stats_pass(boss: &PgBoss) -> StatsPass {
    let settings = boss.settings();
    match settings.persist_queue_stats {
        true => StatsPass::throughput(
            settings
                .monitor_interval
                .max(settings.supervise_interval)
                .as_secs(),
        ),
        false => StatsPass::Monitor,
    }
}

fn by_table(queues: &[Queue]) -> BTreeMap<&str, Vec<String>> {
    queues.iter().fold(BTreeMap::new(), |mut tables, queue| {
        tables
            .entry(queue.table())
            .or_insert_with(Vec::new)
            .push(queue.name().to_string());
        tables
    })
}

/// Counts and expires a chunk of queues. Returns how long the stats aggregate scanned, zero when
/// it did not run here.
async fn monitor(
    boss: &PgBoss,
    table: &str,
    names: &[String],
) -> Result<std::time::Duration, Error> {
    let schema = boss.schema();
    let claim = claim_monitor(schema);
    let claimed: Vec<(String, bool)> = timed(
        boss,
        &claim,
        sqlx::query_as(safe(claim.clone()))
            .bind(names)
            .bind(boss.settings().monitor_interval.as_secs_f64())
            .fetch_all(boss.pool()),
    )
    .await?;
    let Some(refresh) = claimed.first().map(|(_, refresh)| *refresh) else {
        return Ok(std::time::Duration::ZERO);
    };
    let mut scanned = std::time::Duration::ZERO;
    let queues: Vec<String> = claimed.into_iter().map(|(name, _)| name).collect();

    if refresh {
        let stats_sql = cache_queue_stats(schema, table, stats_pass(boss));
        let statement = stats_sql.clone();
        let began = std::time::Instant::now();
        let counted = boss
            .db()
            .try_locked(
                schema,
                QUEUE_STATS_LOCK,
                async |connection: &mut PgConnection| {
                    sqlx::query_as::<_, Counted>(safe(stats_sql))
                        .bind(&queues)
                        .fetch_all(connection)
                        .await
                        .map_err(Error::from)
                },
            )
            .await?;
        let elapsed = began.elapsed();
        warn_if_slow(boss, elapsed, &statement).await;
        match counted {
            Some(rows) => {
                if !rows.is_empty() {
                    scanned = elapsed;
                }
                if boss.settings().persist_queue_stats && !rows.is_empty() {
                    record_snapshots(boss, &rows).await?;
                    scanned += true_up(boss, table, &rows).await?;
                }
                warn_on_backlog(boss, &rows).await;
                warn_on_paused(boss, &rows).await?;
            }
            None => {
                let release = release_monitor(schema);
                timed(
                    boss,
                    &release,
                    sqlx::query(safe(release.clone()))
                        .bind(&queues)
                        .execute(boss.pool()),
                )
                .await?;
            }
        }
    }

    for expiry in Expiry::ALL {
        expire(boss, table, &queues, expiry).await?;
    }
    Ok(scanned)
}

/// Copies the counts this pass wrote into queue_stats, only for the queues it counted.
async fn record_snapshots(boss: &PgBoss, rows: &[Counted]) -> Result<(), Error> {
    let schema = boss.schema();
    let written: Vec<&String> = rows.iter().map(|(name, ..)| name).collect();
    let sql = insert_queue_stats(schema);
    let statement = sql.clone();
    let insert = boss.db().locked(
        schema,
        QUEUE_STATS_INSERT_LOCK,
        async |connection: &mut PgConnection| {
            sqlx::query(safe(sql))
                .bind(written)
                .execute(connection)
                .await
                .map(drop)
                .map_err(Error::from)
        },
    );
    timed(boss, &statement, insert).await
}

/// Revises the recent snapshots of the queues whose check found late commits: a second scan,
/// paid only when the check fires. Returns how long it scanned, zero when it did not run here.
async fn true_up(
    boss: &PgBoss,
    table: &str,
    rows: &[Counted],
) -> Result<std::time::Duration, Error> {
    let late: Vec<&String> = rows
        .iter()
        .filter(|(.., late)| *late)
        .map(|(name, ..)| name)
        .collect();
    if late.is_empty() || boss.is_stopped() {
        return Ok(std::time::Duration::ZERO);
    }
    let schema = boss.schema();
    let sql = true_up_queue_stats(schema, table, TRUE_UP_HORIZON_SECONDS);
    let statement = sql.clone();
    let began = std::time::Instant::now();
    let ran = boss
        .db()
        .try_locked(
            schema,
            QUEUE_STATS_LOCK,
            async |connection: &mut PgConnection| {
                sqlx::query_scalar::<_, i32>(safe(sql))
                    .bind(late)
                    .fetch_one(connection)
                    .await
                    .map_err(Error::from)
            },
        )
        .await?;
    let elapsed = began.elapsed();
    warn_if_slow(boss, elapsed, &statement).await;
    Ok(ran.map_or(std::time::Duration::ZERO, |_| elapsed))
}

/// Raises a backlog warning for each queue with more waiting jobs than its threshold, or the
/// client's when the queue has none.
async fn warn_on_backlog(boss: &PgBoss, rows: &[Counted]) {
    let fallback = i64::from(boss.settings().warning_queue_size);
    for (name, queued, own, _) in rows {
        let threshold = Some(i64::from(*own))
            .filter(|own| *own > 0)
            .unwrap_or(fallback);
        if i64::from(*queued) <= threshold {
            continue;
        }
        let message = format!(
            "{BACKLOG_MESSAGE}: queue \"{name}\" has {queued} jobs in the created or retry state, \
             over its warning threshold of {threshold}. Your queue should be reviewed"
        );
        let data =
            serde_json::json!({"name": name, "queuedCount": queued, "warningQueueSize": own});
        boss.raise_warning(
            WarningType::QueueBacklog,
            &message,
            data,
        )
        .await;
    }
}

/// Runs a maintenance statement and warns when it took longer than the slow query threshold.
async fn timed<T>(
    boss: &PgBoss,
    sql: &str,
    statement: impl std::future::Future<Output = Result<T, impl Into<Error>>>,
) -> Result<T, Error> {
    let began = std::time::Instant::now();
    let value = statement.await.map_err(Into::into)?;
    warn_if_slow(boss, began.elapsed(), sql).await;
    Ok(value)
}

/// Warns about a statement that ran longer than the slow query threshold.
async fn warn_if_slow(boss: &PgBoss, elapsed: std::time::Duration, sql: &str) {
    if elapsed <= boss.settings().warning_slow_query {
        return;
    }
    let data = serde_json::json!({"elapsed": elapsed.as_secs_f64(), "sql": sql});
    boss.raise_warning(
        WarningType::SlowQuery,
        SLOW_QUERY_MESSAGE,
        data,
    )
    .await;
}

/// Warns, at most hourly per pause, about a paused queue that holds jobs nothing will fetch.
async fn warn_on_paused(boss: &PgBoss, rows: &[Counted]) -> Result<(), Error> {
    let waiting: BTreeMap<&str, i32> = rows
        .iter()
        .filter(|(_, queued, _, _)| *queued > 0)
        .map(|(name, queued, _, _)| (name.as_str(), *queued))
        .collect();
    if waiting.is_empty() {
        return Ok(());
    }
    let names: Vec<&str> = waiting.keys().copied().collect();
    let paused: Vec<(String, DateTime<Utc>)> = sqlx::query_as(safe(
        crate::plans::queue::paused_queues(boss.schema()),
    ))
    .bind(names)
    .fetch_all(boss.pool())
    .await?;
    for (name, paused_on) in paused {
        let queued = waiting.get(name.as_str()).copied().unwrap_or_default();
        if !boss.event_bus().warning_due(
            format!("paused:{name}:{paused_on}"),
            PAUSED_WARNING_EVERY,
        ) {
            continue;
        }
        let message = format!(
            "{PAUSED_MESSAGE}: queue \"{name}\" has been paused since {} and has {queued} jobs in the created \
             or retry state. Fetches return none of them until resume_queue() is called",
            paused_on.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
        );
        let data = serde_json::json!({"name": name, "pausedOn": paused_on, "queuedCount": queued});
        boss.raise_warning(WarningType::QueuePaused, &message, data)
            .await;
    }
    Ok(())
}

const SLOW_QUERY_MESSAGE: &str =
    "Warning: slow query. Your queues and/or database server should be reviewed";
const PAUSED_MESSAGE: &str = "Warning: paused queue holds jobs";
const PAUSED_WARNING_EVERY: std::time::Duration = std::time::Duration::from_secs(3600);

async fn expire(
    boss: &PgBoss,
    table: &str,
    queues: &[String],
    expiry: Expiry,
) -> Result<(), Error> {
    let schema = boss.schema();
    let key = expiry.lock_key(table);
    loop {
        let sql = expire_jobs(schema, table, expiry);
        let statement = sql.clone();
        let batch = boss.db().locked(
            schema,
            &key,
            async |connection: &mut PgConnection| {
                sqlx::query_scalar(safe(sql))
                    .bind(queues)
                    .fetch_one(connection)
                    .await
                    .map_err(Error::from)
            },
        );
        let picked: i64 = timed(boss, &statement, batch).await?;
        if picked < EXPIRY_BATCH_SIZE || boss.is_stopped() {
            return Ok(());
        }
    }
}

async fn maintain(boss: &PgBoss, table: &str, names: &[String]) -> Result<(), Error> {
    let schema = boss.schema();
    let claim = claim_maintenance(schema);
    let claimed: Vec<(String, DateTime<Utc>)> = timed(
        boss,
        &claim,
        sqlx::query_as(safe(claim.clone()))
            .bind(names)
            .bind(boss.settings().maintenance_interval.as_secs_f64())
            .fetch_all(boss.pool()),
    )
    .await?;
    for (index, (name, claimed_on)) in claimed.iter().enumerate() {
        if let Err(error) = maintain_queue(boss, table, name).await {
            let unfinished: Vec<&String> = claimed[index..].iter().map(|(name, _)| name).collect();
            let release = release_maintenance(schema);
            timed(
                boss,
                &release,
                sqlx::query(safe(release.clone()))
                    .bind(unfinished)
                    .bind(claimed_on)
                    .execute(boss.pool()),
            )
            .await?;
            return Err(error);
        }
    }
    Ok(())
}

#[derive(Debug, Default, Clone, Copy)]
struct Walk {
    deleted: i64,
    deleted_retained: i64,
    retained: i64,
}

async fn maintain_queue(boss: &PgBoss, table: &str, name: &str) -> Result<(), Error> {
    let schema = boss.schema();
    let lag = retained_before(schema);
    let before: DateTime<Utc> = timed(
        boss,
        &lag,
        sqlx::query_scalar(safe(lag.clone())).fetch_one(boss.pool()),
    )
    .await?;
    let walked = walk_deletion(boss, table, name, before).await;
    match walked {
        Ok(walk) => {
            let count = set_retained_count(schema, table);
            timed(
                boss,
                &count,
                sqlx::query(safe(count.clone()))
                    .bind(name)
                    .bind(i32::try_from(walk.retained).unwrap_or(i32::MAX))
                    .bind(before)
                    .execute(boss.pool()),
            )
            .await?;
        }
        Err((walk, error)) => {
            if walk.deleted > 0 {
                let reduce = reduce_retained_count(schema);
                timed(
                    boss,
                    &reduce,
                    sqlx::query(safe(reduce.clone()))
                        .bind(name)
                        .bind(walk.deleted_retained)
                        .bind(walk.deleted)
                        .execute(boss.pool()),
                )
                .await?;
            }
            return Err(error);
        }
    }
    for side in DependencySide::BOTH {
        walk_dependency_cleanup(boss, table, name, side).await?;
    }
    Ok(())
}

/// Removes, a batch at a time, the dependency rows of a queue whose job on `side` is gone.
/// Returns how many it removed.
async fn walk_dependency_cleanup(
    boss: &PgBoss,
    table: &str,
    name: &str,
    side: DependencySide,
) -> Result<i64, Error> {
    let schema = boss.schema();
    let key = cleanup_dependencies_lock(table);
    let mut removed = 0;
    let mut after: Option<Uuid> = None;
    loop {
        let sql = cleanup_dependencies(schema, table, side);
        let statement = sql.clone();
        let batch = boss.db().locked(
            schema,
            &key,
            async |connection: &mut PgConnection| {
                sqlx::query_as::<_, (Option<Uuid>, i64)>(safe(sql))
                    .bind(name)
                    .bind(after)
                    .bind(DEPENDENCY_CLEANUP_BATCH_SIZE)
                    .fetch_one(connection)
                    .await
                    .map_err(Error::from)
            },
        );
        let (cursor, deleted) = timed(boss, &statement, batch).await?;
        removed += deleted;
        match cursor {
            Some(next) if !boss.is_stopped() => after = Some(next),
            _ => return Ok(removed),
        }
    }
}

async fn walk_deletion(
    boss: &PgBoss,
    table: &str,
    name: &str,
    before: DateTime<Utc>,
) -> Result<Walk, (Walk, Error)> {
    let schema = boss.schema();
    let key = format!("{table}deletion");
    let mut walk = Walk::default();
    let mut after: Option<Uuid> = None;
    loop {
        let sql = deletion(schema, table);
        let statement = sql.clone();
        let batch = boss.db().locked(
            schema,
            &key,
            async |connection: &mut PgConnection| {
                sqlx::query_as(safe(sql))
                    .bind(name)
                    .bind(after)
                    .bind(DELETION_BATCH_SIZE)
                    .bind(before)
                    .fetch_one(connection)
                    .await
                    .map_err(Error::from)
            },
        );
        let batch: Result<(Option<Uuid>, i64, i64, i64), Error> =
            timed(boss, &statement, batch).await;
        let (cursor, deleted, deleted_retained, retained) = batch.map_err(|error| (walk, error))?;
        walk = Walk {
            deleted: walk.deleted + deleted,
            deleted_retained: walk.deleted_retained + deleted_retained,
            retained: walk.retained + retained,
        };
        match cursor {
            Some(next) => after = Some(next),
            None => return Ok(walk),
        }
    }
}

impl PgBoss {
    /// Runs one supervision pass now over every queue: counts each due queue, fails its expired
    /// jobs, deletes its old ones, then maintains job indexes as configured. The background
    /// supervisor does the same on its interval.
    pub async fn supervise(&self) -> Result<(), Error> {
        self.supervise_with(SuperviseOptions::default()).await
    }

    /// Like [`PgBoss::supervise`], for one queue or with another reindex setting. A pass already
    /// running is waited for rather than skipped; a stopping client runs none.
    pub async fn supervise_with(&self, options: SuperviseOptions) -> Result<(), Error> {
        let _serial = self.activity().supervise().await;
        if self.is_stopped() {
            return Ok(());
        }
        let queues = match options.queue() {
            Some(name) => self.get_queue(name.as_str()).await?.into_iter().collect(),
            None => self.get_queues().await?,
        };
        supervise(self, &queues).await?;
        if self.is_stopped() {
            return Ok(());
        }
        let reindex = options.reindex(crate::nurse::configured_options(self));
        let tables = tables_of(&queues);
        crate::nurse::run(self, reindex, tables.as_deref())
            .await
            .map(drop)
    }
}

use std::time::Duration;

use serde_json::Value;

use crate::{
    Error, PgBoss,
    adapters::sql::PgConnection,
    db::{Statement, from_row},
    domain::{
        PersistedWarning, QueueName, QueueStats, QueueStatsOptions, Timestamp, WarningId,
        WarningType, WarningsQuery, read_percentiles,
    },
    plans::{
        stats::{self as plan, StatsPass},
        supervise::{QUEUE_STATS_LOCK, cache_queue_stats},
        warnings,
    },
};

/// How old the live cache may be before a read recounts, unless the monitor runs less often.
const QUEUE_STATS_CACHE_TTL: Duration = Duration::from_secs(60 * 60);
/// How old the live cache may be when the read forces a recount.
const QUEUE_STATS_FORCE_TTL: Duration = Duration::from_secs(60);

/// A stats reading as the cache, a refresh or the history returns it.
#[derive(Debug)]
pub(crate) struct ReadingRow {
    name: String,
    deferred_count: i32,
    queued_count: i32,
    ready_count: i32,
    active_count: i32,
    failed_count: i32,
    total_count: i32,
    created_delta: Option<i32>,
    completed_delta: Option<i32>,
    failed_delta: Option<i32>,
    delta_seconds: Option<i32>,
    delta_on: Option<Timestamp>,
    wait_bins: Option<Vec<Option<i32>>>,
    run_bins: Option<Vec<Option<i32>>>,
    ready_oldest_seconds: Option<i32>,
    table_name: Option<String>,
    captured_on: Option<Timestamp>,
    cache_age_ms: Option<f64>,
    monitor_backoff: Option<bool>,
}

from_row!(ReadingRow {
    name,
    deferred_count,
    queued_count,
    ready_count,
    active_count,
    failed_count,
    total_count,
    created_delta,
    completed_delta,
    failed_delta,
    delta_seconds,
    delta_on,
    wait_bins,
    run_bins,
    ready_oldest_seconds,
    table_name,
    captured_on,
    cache_age_ms,
    monitor_backoff,
});

/// A histogram as stored, an empty slot counting as zero.
fn bins(stored: Option<Vec<Option<i32>>>) -> Option<Vec<i64>> {
    stored.map(|slots| {
        slots
            .into_iter()
            .map(|slot| i64::from(slot.unwrap_or_default()))
            .collect()
    })
}

impl ReadingRow {
    /// The reading as callers see it. Only `counted` readings, recorded snapshots, carry the
    /// throughput and latency of an interval; the live cache serves gauges alone.
    fn into_stats(self, counted: bool, percents: Option<&[f64]>) -> QueueStats {
        let when = |value| if counted { value } else { None };
        let wait_bins = if counted { bins(self.wait_bins) } else { None };
        let run_bins = if counted { bins(self.run_bins) } else { None };
        let percentiles = percents.map(|percents| {
            read_percentiles(
                percents,
                wait_bins.as_deref(),
                run_bins.as_deref(),
            )
        });
        QueueStats {
            name: self.name,
            deferred_count: self.deferred_count,
            queued_count: self.queued_count,
            ready_count: self.ready_count,
            active_count: self.active_count,
            failed_count: self.failed_count,
            total_count: self.total_count,
            created_delta: when(self.created_delta),
            completed_delta: when(self.completed_delta),
            failed_delta: when(self.failed_delta),
            delta_seconds: when(self.delta_seconds),
            delta_on: if counted { self.delta_on } else { None },
            wait_bins,
            run_bins,
            ready_oldest_seconds: when(self.ready_oldest_seconds),
            captured_on: self.captured_on.unwrap_or_else(Timestamp::now),
            percentiles,
        }
    }
}

#[derive(Debug)]
struct WarningRow {
    id: WarningId,
    kind: String,
    message: String,
    data: Option<Value>,
    created_on: Timestamp,
}

from_row!(WarningRow {
    id,
    kind[column = "type"],
    message,
    data,
    created_on,
});

impl From<WarningRow> for PersistedWarning {
    fn from(row: WarningRow) -> Self {
        PersistedWarning {
            id: row.id,
            kind: WarningType::from(row.kind),
            message: row.message,
            data: row.data,
            created_on: row.created_on,
        }
    }
}

impl PgBoss {
    /// A queue's counts. With `persist_queue_stats` on, its recorded history, newest first, raw or
    /// bucketed; otherwise one reading of the live cache, recounted when it is stale.
    pub async fn get_queue_stats(
        &self,
        name: &str,
        options: QueueStatsOptions,
    ) -> Result<Vec<QueueStats>, Error> {
        let name = QueueName::try_from(name)?;
        let percents = options.percentiles.as_deref();
        if self.settings().persist_queue_stats {
            self.queue_cache(&name).await?;
            let sql = match options.bucket {
                Some(bucket) => {
                    plan::queue_stats_history_bucketed(self.schema(), options.aggregate, bucket)
                }
                None => plan::queue_stats_history(self.schema()),
            };
            let query = Statement::new(sql)
                .bind(name.as_str())
                .bind(options.from)
                .bind(options.to)
                .bind(i64::from(options.limit));
            let query = match options.bucket {
                Some(bucket) => query.bind(i64::from(bucket.width())),
                None => query,
            };
            let rows = query.fetch_all::<ReadingRow>(&mut self.pool()).await?;
            return Ok(rows
                .into_iter()
                .map(|row| row.into_stats(true, percents))
                .collect());
        }

        let cached = Statement::new(plan::queue_stats_cache(self.schema()))
            .bind(name.as_str())
            .fetch_optional::<ReadingRow>(&mut self.pool())
            .await?
            .ok_or_else(|| Error::QueueNotFound(name.to_string()))?;
        let budget = match options.force {
            true => QUEUE_STATS_FORCE_TTL,
            false => QUEUE_STATS_CACHE_TTL
                .max(self.settings().monitor_interval)
                .max(self.settings().supervise_interval),
        };
        let fresh = cached
            .cache_age_ms
            .is_some_and(|age| age <= budget.as_secs_f64() * 1000.0);
        let backed_off = cached.monitor_backoff == Some(true) && cached.captured_on.is_some();
        if fresh || backed_off {
            return Ok(vec![cached.into_stats(false, percents)]);
        }
        let refreshed = self.refresh_queue_stats(&name, &cached).await?;
        Ok(vec![
            refreshed.unwrap_or(cached).into_stats(false, percents),
        ])
    }

    /// Recounts one queue for a read that found its cache stale. A queue never counted recounts
    /// regardless; otherwise it backs off to the cache when another client is counting.
    async fn refresh_queue_stats(
        &self,
        name: &QueueName,
        cached: &ReadingRow,
    ) -> Result<Option<ReadingRow>, Error> {
        let Some(table) = cached.table_name.as_deref() else {
            return Ok(None);
        };
        let sql = cache_queue_stats(self.schema(), table, StatsPass::Refresh);
        let names = vec![name.to_string()];
        if cached.captured_on.is_none() {
            return Statement::new(sql)
                .bind(&names)
                .fetch_optional::<ReadingRow>(&mut self.pool())
                .await;
        }
        self.db()
            .try_locked(
                self.schema(),
                QUEUE_STATS_LOCK,
                async |connection: &mut PgConnection| {
                    Statement::new(sql)
                        .bind(&names)
                        .fetch_optional::<ReadingRow>(connection)
                        .await
                },
            )
            .await
            .map(Option::flatten)
    }

    /// Persisted warnings, newest first.
    pub async fn get_warnings(&self, query: WarningsQuery) -> Result<Vec<PersistedWarning>, Error> {
        let rows: Vec<WarningRow> = Statement::new(warnings::get_warnings(self.schema()))
            .bind(query.kind.as_ref().map(WarningType::as_str))
            .bind(i64::from(query.limit))
            .bind(query.after)
            .fetch_all(&mut self.pool())
            .await?;
        if let (Some(after), true) = (query.after, rows.is_empty()) {
            let exists: bool = Statement::new(warnings::warning_exists(self.schema()))
                .bind(after)
                .fetch_scalar(&mut self.pool())
                .await?;
            if !exists {
                return Err(Error::InvalidOption {
                    option: "after",
                    rule: "must name a warning that still exists",
                });
            }
        }
        Ok(rows.into_iter().map(PersistedWarning::from).collect())
    }

    /// Logs a warning, and writes it to the warning table when `persist_warnings` is on. A failed
    /// write is logged, never returned.
    pub(crate) async fn raise_warning(&self, kind: WarningType, message: &str, data: Value) {
        self.event_bus()
            .warning(&kind, message.to_string(), data.clone());
        if !self.settings().persist_warnings {
            return;
        }
        let written = Statement::new(warnings::insert_warning(self.schema()))
            .bind(kind.as_str())
            .bind(message)
            .bind(data.to_string())
            .execute(&mut self.pool())
            .await;
        if let Err(error) = written {
            tracing::error!(%error, "persisting a warning failed");
        }
    }
}

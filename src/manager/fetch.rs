//! Claiming jobs: the plain fetch, the two-step fetch with a group option, and the recount that
//! hands back what a racing fetch claimed past a group's limit.

use std::{
    collections::{HashMap, HashSet},
    time::Instant,
};

use sqlx::{FromRow, Row, postgres::PgRow};

use crate::{
    Error, PgBoss,
    db::{Db, safe},
    domain::{
        FetchOptions, GroupConcurrency, Job, JobDetails, JobFilter, JobId, Queue, QueuePolicy,
        group_fetch::{
            Claimed, FullScanKey, LocalSnapshot, MAX_HOP_GROUPS, MAX_HOP_VISITS, NextStep,
            RACE_JITTER, RACE_RETRIES, WindowStatus, window_size,
        },
    },
    manager::jobs::sql_state,
    plans::{
        fetch::{
            Fetch, GroupHop, HOP_CURSOR, WINDOW_FILTERED, WINDOW_INDEX_READY, WINDOW_LOCKED,
            WINDOW_READ, fetch_group_hop, fetch_group_window, fetch_next_jobs,
        },
        notify::notify_queue,
    },
    rows::{JobDetailsRow, JobRow},
};

/// A unique violation from a policy or singleton index: a concurrent fetch won the same slot, so
/// this one claimed nothing.
const UNIQUE_VIOLATION: &str = "23505";
/// The transaction is aborted: nothing after the first refusal can run.
const TRANSACTION_ABORTED: &str = "25P02";
/// The column every claimed row has, and the status-only row of a group step lacks.
const ID: &str = "id";

/// A parameter a group hop binds after the filter's five.
enum HopParam {
    Text(String),
    Int(i32),
}

impl PgBoss {
    /// Claims jobs that are ready and marks them active.
    pub async fn fetch(&self, name: &str, options: FetchOptions) -> Result<Vec<Job>, Error> {
        self.telemetry()
            .receive(name, || {
                self.fetch_untraced(name, options)
            })
            .await
    }

    /// A fetch inside a caller's transaction: one claim statement, then, with group limits, the
    /// recount and give-back on the same connection. No retry after a race, since the jobs given
    /// back are the caller's own and it would claim them again, and no local wake, since nothing
    /// has committed.
    pub(crate) async fn fetch_inline(
        &self,
        connection: &mut sqlx::PgConnection,
        name: &str,
        options: FetchOptions,
    ) -> Result<Vec<Job>, Error> {
        self.telemetry()
            .receive(name, || async move {
                let mut db = connection;
                let queue = self.queue_for(name).await?;
                let fetch = Fetch {
                    policy: queue.policy(),
                    limit: options.batch_size,
                    details: false,
                    ignore_start_after: options.ignore_start_after,
                    group_limited: options.filter.group_concurrency.is_some(),
                    trace_context: self.telemetry().enabled(),
                };
                let sql = fetch_next_jobs(
                    self.schema(),
                    queue.table(),
                    queue.name(),
                    fetch,
                );
                let claimed = self
                    .claim_rows(
                        &mut db,
                        &queue,
                        sql,
                        &options.filter,
                        Vec::new(),
                    )
                    .await
                    .and_then(decode_claims::<JobRow, Job>)?;
                let Some(limits) = &options.filter.group_concurrency else {
                    return Ok(claimed);
                };
                let (kept, given_back) = self.recount(&mut db, &queue, claimed, limits).await?;
                if !given_back.is_empty() {
                    self.announce_given_back(&mut db, &queue).await?;
                }
                Ok(kept)
            })
            .await
    }

    /// Like [`PgBoss::fetch`], but returns every stored field of each job.
    pub async fn fetch_details(
        &self,
        name: &str,
        options: FetchOptions,
    ) -> Result<Vec<JobDetails>, Error> {
        self.claim::<JobDetailsRow, JobDetails>(name, &options, true, None)
            .await
    }

    /// A fetch with no `receive` span, for workers, which poll.
    pub(crate) async fn fetch_untraced(
        &self,
        name: &str,
        options: FetchOptions,
    ) -> Result<Vec<Job>, Error> {
        self.claim::<JobRow, Job>(name, &options, false, None).await
    }

    /// Claims a batch. A fetch with a group option reads a bounded window first, then hops over
    /// the waiting groups or scans them all; with group limits, it counts the groups again once
    /// its claims committed and hands back what a racing fetch took past a limit. When racing
    /// fetches all handed everything back, it tries again after a random pause.
    pub(crate) async fn claim<R, T>(
        &self,
        name: &str,
        options: &FetchOptions,
        details: bool,
        local: Option<LocalSnapshot>,
    ) -> Result<Vec<T>, Error>
    where
        R: for<'r> FromRow<'r, PgRow> + Send + Unpin,
        T: TryFrom<R, Error = Error> + Claimed,
    {
        let queue = self.queue_for(name).await?;
        let fetch = Fetch {
            policy: queue.policy(),
            limit: options.batch_size,
            details,
            ignore_start_after: options.ignore_start_after,
            group_limited: options.filter.group_concurrency.is_some(),
            trace_context: self.telemetry().enabled(),
        };
        let grouped = queue.policy() != QueuePolicy::KeyStrictFifo
            && (options.filter.group_concurrency.is_some()
                || !options.filter.ignore_groups.is_empty());
        let mut attempt = 0;
        loop {
            let claimed: Vec<T> = match grouped {
                true => {
                    self.claim_grouped::<R, T>(&queue, options, fetch, local.clone())
                        .await?
                }
                false => {
                    let sql = fetch_next_jobs(
                        self.schema(),
                        queue.table(),
                        queue.name(),
                        fetch,
                    );
                    self.claim_rows(
                        &mut self.pool(),
                        &queue,
                        sql,
                        &options.filter,
                        Vec::new(),
                    )
                    .await
                    .and_then(decode_claims::<R, T>)?
                }
            };
            let Some(limits) = &options.filter.group_concurrency else {
                return Ok(claimed);
            };
            let (kept, given_back) = self
                .recount(
                    &mut self.pool(),
                    &queue,
                    claimed,
                    limits,
                )
                .await?;
            if kept.is_empty() && !given_back.is_empty() && attempt < RACE_RETRIES {
                attempt += 1;
                tokio::time::sleep(jitter()).await;
                continue;
            }
            if !given_back.is_empty() {
                self.announce_given_back(&mut self.pool(), &queue).await?;
            }
            return Ok(kept);
        }
    }

    /// The window, then the hop or the full scan when the window came up short.
    async fn claim_grouped<R, T>(
        &self,
        queue: &Queue,
        options: &FetchOptions,
        fetch: Fetch,
        local: Option<LocalSnapshot>,
    ) -> Result<Vec<T>, Error>
    where
        R: for<'r> FromRow<'r, PgRow> + Send + Unpin,
        T: TryFrom<R, Error = Error> + Claimed,
    {
        let window = window_size(fetch.limit);
        let sql = fetch_group_window(
            self.schema(),
            queue.table(),
            queue.name(),
            fetch,
            window,
        );
        let rows = self
            .claim_rows(
                &mut self.pool(),
                queue,
                sql,
                &options.filter,
                Vec::new(),
            )
            .await?;
        let status = rows.first().map(window_status).transpose()?;
        let first = decode_claims::<R, T>(rows)?;
        let key = FullScanKey {
            name: queue.name().clone(),
            min_priority: options.filter.min_priority,
            max_priority: options.filter.max_priority,
            ignore_start_after: options.ignore_start_after,
        };
        let now = Instant::now();
        let due = self.with_group_fetch(|state| state.full_scan_due(&key, now));
        let step = status.map_or(NextStep::Done, |status| {
            status.next_step(fetch.limit, window, due)
        });
        if step == NextStep::FullScan {
            self.with_group_fetch(|state| state.ran_full_scan(&key, now));
        }
        if step == NextStep::Done {
            return Ok(first);
        }
        let rest = self
            .claim_rest::<R, T>(
                queue, options, fetch, local, &first, step, &key,
            )
            .await;
        match rest {
            Ok(rest) => Ok(first.into_iter().chain(rest).collect()),
            // The window's claims have committed: hand them out and report the error, rather
            // than strand them active with no worker until they expire.
            Err(error) if !first.is_empty() => {
                self.event_bus().error("fetch", &error);
                Ok(first)
            }
            Err(error) => Err(error),
        }
    }

    /// The second step of a group fetch: the hop or the full scan, for the rest of the batch.
    #[allow(clippy::too_many_arguments)]
    async fn claim_rest<R, T>(
        &self,
        queue: &Queue,
        options: &FetchOptions,
        fetch: Fetch,
        local: Option<LocalSnapshot>,
        first: &[T],
        step: NextStep,
        key: &FullScanKey,
    ) -> Result<Vec<T>, Error>
    where
        R: for<'r> FromRow<'r, PgRow> + Send + Unpin,
        T: TryFrom<R, Error = Error> + Claimed,
    {
        let rest_fetch = Fetch {
            limit: fetch.limit.saturating_sub(first.len() as u32).max(1),
            ..fetch
        };
        // The window's claims are not in the worker's local counts yet.
        let local = local.map(|local| {
            local.with_claims(first.iter().filter_map(|claim| claim.job().group_id()))
        });
        let mut filter = options.filter.clone();
        if let Some(local) = &local {
            filter.ignore_groups.extend(local.full());
        }
        match step {
            NextStep::FullScan => {
                let sql = fetch_next_jobs(
                    self.schema(),
                    queue.table(),
                    queue.name(),
                    rest_fetch,
                );
                let claimed = self
                    .claim_rows(
                        &mut self.pool(),
                        queue,
                        sql,
                        &filter,
                        Vec::new(),
                    )
                    .await
                    .and_then(decode_claims::<R, T>)?;
                if claimed.iter().any(|claim| claim.job().group_id().is_none()) {
                    self.with_group_fetch(|state| state.rescan(key));
                }
                Ok(claimed)
            }
            NextStep::Hop | NextStep::Done => {
                let hop = GroupHop {
                    cursor: self.with_group_fetch(|state| state.cursor(queue.name())),
                    max_groups: MAX_HOP_GROUPS,
                    max_visits: MAX_HOP_VISITS,
                    local_max: local.as_ref().map(|local| local.max_limit),
                    max_group_limit: options
                        .filter
                        .group_concurrency
                        .as_ref()
                        .map_or(0, GroupConcurrency::max_limit),
                };
                let params = hop
                    .cursor
                    .iter()
                    .map(|cursor| HopParam::Text(cursor.clone()))
                    .chain(local.iter().flat_map(|local| {
                        [
                            HopParam::Int(i32::try_from(local.max_limit).unwrap_or(i32::MAX)),
                            HopParam::Text(local.active_json()),
                        ]
                    }))
                    .collect();
                let sql = fetch_group_hop(
                    self.schema(),
                    queue.table(),
                    queue.name(),
                    rest_fetch,
                    &hop,
                );
                let rows = self
                    .claim_rows(
                        &mut self.pool(),
                        queue,
                        sql,
                        &filter,
                        params,
                    )
                    .await?;
                let cursor = rows
                    .first()
                    .map(|row| row.try_get::<Option<String>, _>(HOP_CURSOR))
                    .transpose()?
                    .flatten();
                self.with_group_fetch(|state| state.advance(queue.name(), cursor));
                decode_claims::<R, T>(rows)
            }
        }
    }

    /// Runs a claim statement with the filter's five parameters and any of the hop's. A unique
    /// violation means a concurrent fetch won the same slot, and counts as an empty fetch.
    async fn claim_rows(
        &self,
        db: &mut impl Db,
        queue: &Queue,
        sql: String,
        filter: &JobFilter,
        params: Vec<HopParam>,
    ) -> Result<Vec<PgRow>, Error> {
        let limits = filter.group_concurrency.as_ref();
        let query = sqlx::query(safe(sql))
            .bind(filter.min_priority)
            .bind(filter.max_priority)
            .bind(limits.map(|limits| i64::from(limits.default)))
            .bind(limits.and_then(GroupConcurrency::tiers_json))
            .bind((!filter.ignore_groups.is_empty()).then(|| filter.ignore_groups.clone()));
        let query = params.into_iter().fold(query, |query, param| match param {
            HopParam::Text(text) => query.bind(text),
            HopParam::Int(int) => query.bind(int),
        });
        match query.fetch_all(db.exec()).await {
            Ok(rows) => Ok(rows),
            // Inside a caller's transaction the refusal aborted it: report it rather than an
            // empty fetch the caller could not build on.
            Err(error)
                if db.autocommits() && sql_state(&error).as_deref() == Some(UNIQUE_VIOLATION) =>
            {
                Ok(Vec::new())
            }
            Err(error) => Err(self.on_missing_table(queue, error)),
        }
    }

    /// Counts the claimed groups' running jobs and hands back the claims past a limit. Returns
    /// the claims kept and the ids handed back.
    async fn recount<T: Claimed>(
        &self,
        db: &mut impl Db,
        queue: &Queue,
        claimed: Vec<T>,
        limits: &GroupConcurrency,
    ) -> Result<(Vec<T>, HashSet<JobId>), Error> {
        let groups: Vec<String> = claimed
            .iter()
            .filter_map(|claim| claim.job().group_id().map(String::from))
            .collect();
        if groups.is_empty() {
            return Ok((claimed, HashSet::new()));
        }
        let counts: Vec<(String, i32)> = sqlx::query_as(safe(
            crate::plans::fetch::active_group_counts(self.schema(), queue.table()),
        ))
        .bind(queue.name().as_str())
        .bind(&groups)
        .fetch_all(db.exec())
        .await?;
        let running: HashMap<String, u32> = counts
            .into_iter()
            .map(|(group, count)| {
                (
                    group,
                    u32::try_from(count).unwrap_or_default(),
                )
            })
            .collect();
        let excess = crate::domain::group_fetch::excess_claims(&claimed, running, limits);
        if excess.is_empty() {
            return Ok((claimed, HashSet::new()));
        }
        let given_back = self.give_back(db, queue, &excess).await?;
        let kept = claimed
            .into_iter()
            .filter(|claim| !given_back.contains(&claim.job().id()))
            .collect();
        Ok((kept, given_back))
    }

    /// Puts claims back to created. A policy index can refuse one on its way back (a stately key
    /// whose created slot filled since), and one refusal fails the whole statement, so then each
    /// goes back alone and the refused ones stay claimed and run.
    async fn give_back(
        &self,
        db: &mut impl Db,
        queue: &Queue,
        ids: &[JobId],
    ) -> Result<HashSet<JobId>, Error> {
        let sql = crate::plans::update::restore_jobs(self.schema(), queue.table());
        let restored = sqlx::query(safe(sql.clone()))
            .bind(queue.name().as_str())
            .bind(ids)
            .execute(db.exec())
            .await;
        match restored {
            Ok(_) => return Ok(ids.iter().copied().collect()),
            // A caller's transaction is aborted by the refusal: nothing else can run in it.
            Err(error)
                if !db.autocommits() || sql_state(&error).as_deref() != Some(UNIQUE_VIOLATION) =>
            {
                return Err(error.into());
            }
            Err(_) if ids.len() == 1 => return Ok(HashSet::new()),
            Err(_) => {}
        }
        let restore = |ids: Vec<JobId>| {
            let sql = sql.clone();
            async move {
                sqlx::query(safe(sql))
                    .bind(queue.name().as_str())
                    .bind(ids)
                    .execute(self.pool())
                    .await
            }
        };
        let mut given_back = HashSet::new();
        for id in ids {
            match restore(vec![*id]).await {
                Ok(_) => {
                    given_back.insert(*id);
                }
                Err(error) => match sql_state(&error).as_deref() {
                    Some(UNIQUE_VIOLATION) => {}
                    Some(TRANSACTION_ABORTED) => break,
                    _ => return Err(error.into()),
                },
            }
        }
        Ok(given_back)
    }

    /// Claims handed back send no NOTIFY of their own: ask for another round, so the free slot
    /// does not wait out the polling interval.
    async fn announce_given_back(&self, db: &mut impl Db, queue: &Queue) -> Result<(), Error> {
        if queue.notify() && self.settings().listen {
            sqlx::query(safe(notify_queue(
                self.schema(),
                queue.name(),
            )))
            .execute(db.exec())
            .await?;
        }
        if db.autocommits() {
            self.wake_workers(queue.name());
        }
        Ok(())
    }
}

/// The window's status, from the columns every row of it carries.
fn window_status(row: &PgRow) -> Result<WindowStatus, Error> {
    let count = |column: &str| -> Result<Option<u32>, Error> {
        Ok(row
            .try_get::<Option<i32>, _>(column)?
            .map(|count| u32::try_from(count).unwrap_or_default()))
    };
    Ok(WindowStatus {
        locked: count(WINDOW_LOCKED)?.unwrap_or_default(),
        read: count(WINDOW_READ)?,
        filtered: count(WINDOW_FILTERED)?,
        index_ready: row.try_get(WINDOW_INDEX_READY)?,
    })
}

/// The claimed rows as jobs, leaving out a status-only row.
fn decode_claims<R, T>(rows: Vec<PgRow>) -> Result<Vec<T>, Error>
where
    R: for<'r> FromRow<'r, PgRow>,
    T: TryFrom<R, Error = Error>,
{
    rows.iter()
        .filter_map(
            |row| match row.try_get::<Option<JobId>, _>(ID) {
                Ok(Some(_)) => Some(R::from_row(row).map_err(Error::from).and_then(T::try_from)),
                Ok(None) => None,
                Err(error) => Some(Err(error.into())),
            },
        )
        .collect()
}

/// A random pause up to [`RACE_JITTER`], so one of the racing fetches wins.
fn jitter() -> std::time::Duration {
    let millis = u64::try_from(RACE_JITTER.as_millis()).unwrap_or(1).max(1);
    let random =
        u64::try_from(uuid::Uuid::new_v4().as_u128() % u128::from(millis)).unwrap_or_default();
    std::time::Duration::from_millis(random)
}

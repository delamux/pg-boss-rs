//! Job-index bloat maintenance: finds sparse job indexes left by drained backlogs and rebuilds them
//! with REINDEX CONCURRENTLY, at most once per interval across every instance.

use std::{
    collections::{BTreeMap, HashSet},
    sync::Mutex,
    time::Duration,
};

use tokio::time::Instant;

use crate::{
    Error, PgBoss, PgBossBuilder,
    db::safe,
    domain::{IndexBloat, ReindexOptions, ReindexReport, WarningType},
    plans::reindex as plan,
};

const MAX_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);
const MIN_INTERVAL: Duration = Duration::from_secs(1);
/// SQLSTATE for a statement that cannot run inside a transaction block.
const IN_TRANSACTION_ERROR: &str = "25001";

/// How a client maintains job indexes. Rebuilding is on by default, every 24 hours.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct ReindexConfig {
    /// `None` keeps detecting and warning about bloat but never rebuilds.
    options: Option<ReindexOptions>,
    interval: Duration,
}

impl Default for ReindexConfig {
    fn default() -> Self {
        Self {
            options: Some(ReindexOptions::default()),
            interval: MAX_INTERVAL,
        }
    }
}

impl ReindexConfig {
    pub(crate) fn validate(&self) -> Result<(), Error> {
        if !(MIN_INTERVAL..=MAX_INTERVAL).contains(&self.interval) {
            return Err(Error::InvalidOption {
                option: "reindex_interval",
                rule: "must be between 1 second and 24 hours",
            });
        }
        match self.options.is_some_and(|options| options.force) {
            true => Err(Error::InvalidOption {
                option: "reindex.force",
                rule: "cannot be configured; pass it to an explicit reindex call",
            }),
            false => Ok(()),
        }
    }
}

impl PgBossBuilder {
    /// Thresholds for the background job-index rebuild. Rebuilding is on by default.
    pub fn reindex(mut self, options: ReindexOptions) -> Self {
        self.reindex.options = Some(options);
        self
    }

    /// Keeps reporting bloated job indexes but never rebuilds them.
    pub fn disable_reindex(mut self) -> Self {
        self.reindex.options = None;
        self
    }

    /// How often bloated job indexes are looked for. Defaults to 24h.
    pub fn reindex_interval(mut self, interval: Duration) -> Self {
        self.reindex.interval = interval;
        self
    }
}

/// Reindex configuration plus what this instance remembers between passes.
#[derive(Debug)]
pub(crate) struct Nurse {
    config: ReindexConfig,
    state: Mutex<NurseState>,
    vacuum: Mutex<crate::domain::vacuum::VacuumWatch>,
}

#[derive(Debug, Default)]
struct NurseState {
    /// Bloated indexes already warned about, so a standing condition warns once.
    warned: HashSet<String>,
    /// Next detection-only pass, throttled locally since it takes no shared claim.
    detect_after: Option<Instant>,
    /// Why rebuilding cannot work on this connection, once learned.
    unavailable: Option<String>,
}

impl Nurse {
    pub(crate) fn new(config: ReindexConfig) -> Self {
        Self {
            config,
            state: Mutex::default(),
            vacuum: Mutex::default(),
        }
    }

    /// What the vacuum checks carry between passes.
    pub(crate) fn vacuum(&self) -> &Mutex<crate::domain::vacuum::VacuumWatch> {
        &self.vacuum
    }

    fn unavailable(&self) -> Option<String> {
        self.state
            .lock()
            .ok()
            .and_then(|state| state.unavailable.clone())
    }

    fn mark_unavailable(&self, reason: &str) {
        if let Ok(mut state) = self.state.lock() {
            state.unavailable = Some(reason.to_string());
        }
    }

    /// Whether a detection-only pass is due; claims the next window when it is.
    fn take_detection_window(&self) -> bool {
        let now = Instant::now();
        self.state
            .lock()
            .map(
                |mut state| match state.detect_after.is_some_and(|after| now < after) {
                    true => false,
                    false => {
                        state.detect_after = Some(now + self.config.interval);
                        true
                    }
                },
            )
            .unwrap_or(false)
    }

    /// Replaces the warned set with `still_bloated`, returning the ones not warned about before.
    fn newly_bloated(&self, still_bloated: HashSet<String>) -> HashSet<String> {
        self.state
            .lock()
            .map(|mut state| {
                let fresh = still_bloated.difference(&state.warned).cloned().collect();
                state.warned = still_bloated;
                fresh
            })
            .unwrap_or_default()
    }
}

/// The reindex options this client is configured with: `None` detects without rebuilding.
pub(crate) fn configured_options(boss: &PgBoss) -> Option<ReindexOptions> {
    boss.nurse().config.options
}

/// How often this client's background reindex runs.
pub(crate) fn configured_interval(boss: &PgBoss) -> Duration {
    boss.nurse().config.interval
}

/// One reindex pass over the job tables in `scope`, every job table when `None`. `options` of
/// `None` detects and warns without rebuilding.
pub(crate) async fn run(
    boss: &PgBoss,
    options: Option<ReindexOptions>,
    scope: Option<&[String]>,
) -> Result<ReindexReport, Error> {
    let nurse = boss.nurse();
    let thresholds = options.unwrap_or_default();
    let unavailable = nurse.unavailable();
    let rebuilding = options.is_some() && unavailable.is_none();
    let force = rebuilding && thresholds.force;

    let due = match (force, rebuilding) {
        (true, _) => true,
        (false, true) => claim_window(boss, nurse.config.interval).await?,
        (false, false) => nurse.take_detection_window(),
    };
    if !due || boss.is_stopped() {
        return Ok(ReindexReport::default());
    }

    let bloated = bloated_indexes(boss, &thresholds, scope).await?;
    let candidates = match (rebuilding, force) {
        (false, _) => Vec::new(),
        (true, true) => job_indexes(boss, scope).await?,
        (true, false) => bloated.clone(),
    };
    let targets: Vec<IndexBloat> = candidates
        .into_iter()
        .filter(|index| index.rebuildable(&thresholds))
        .collect();
    let dropped_leftovers = match targets.is_empty() {
        true => Vec::new(),
        false => drop_leftovers(boss).await,
    };

    let mut rebuilt = Vec::new();
    let mut failed = Vec::new();
    for target in &targets {
        if boss.is_stopped() {
            break;
        }
        match execute_ddl(
            boss,
            plan::reindex_index(boss.schema(), &target.name),
        )
        .await
        {
            Ok(()) => rebuilt.push(target.name.clone()),
            Err(error) => {
                let message = error.to_string();
                failed.push((target.name.clone(), message.clone()));
                if is_in_transaction(&error) {
                    nurse.mark_unavailable(&message);
                    break;
                }
            }
        }
    }

    warn_bloat(
        boss, &bloated, &rebuilt, &failed, rebuilding,
    )
    .await;
    Ok(ReindexReport {
        bloated,
        rebuilt,
        failed,
        dropped_leftovers,
        ran: true,
    })
}

/// The REINDEX statements an operator would run, for installations that cannot run them. No
/// ownership filter, and no size cap unless options are given.
pub(crate) async fn reindex_commands(
    boss: &PgBoss,
    options: Option<ReindexOptions>,
) -> Result<Vec<String>, Error> {
    let thresholds = options.unwrap_or_default();
    let rows = match thresholds.force {
        true => job_indexes(boss, None).await?,
        false => bloated_indexes(boss, &thresholds, None).await?,
    };
    let targets: Vec<&str> = rows
        .iter()
        .filter(|index| {
            options.is_none_or(|options| {
                u64::try_from(index.bytes).is_ok_and(|bytes| bytes <= options.max_index_bytes)
            })
        })
        .map(|index| index.name.as_str())
        .collect();
    if targets.is_empty() {
        return Ok(Vec::new());
    }
    let leftovers = leftover_names(boss, true).await?;
    Ok(plan::reindex_commands(
        boss.schema(),
        targets,
        &leftovers,
    ))
}

async fn claim_window(boss: &PgBoss, interval: Duration) -> Result<bool, Error> {
    let claimed: Option<i32> = sqlx::query_scalar(safe(plan::claim_reindex(boss.schema())))
        .bind(interval.as_secs_f64())
        .fetch_optional(boss.pool())
        .await?;
    Ok(claimed.is_some())
}

type IndexRow = (String, String, i32, f64, i64, bool);

fn index_bloat((name, table, pages, entries, bytes, owned): IndexRow) -> IndexBloat {
    IndexBloat {
        name,
        table,
        pages,
        entries,
        bytes,
        owned,
    }
}

async fn bloated_indexes(
    boss: &PgBoss,
    thresholds: &ReindexOptions,
    scope: Option<&[String]>,
) -> Result<Vec<IndexBloat>, Error> {
    let rows: Vec<IndexRow> = sqlx::query_as(safe(plan::bloated_indexes(
        boss.schema(),
    )))
    .bind(scope)
    .bind(i64::from(thresholds.min_pages))
    .bind(thresholds.max_entries_per_page)
    .bind(thresholds.min_size_ratio)
    .fetch_all(boss.pool())
    .await?;
    Ok(rows.into_iter().map(index_bloat).collect())
}

async fn job_indexes(boss: &PgBoss, scope: Option<&[String]>) -> Result<Vec<IndexBloat>, Error> {
    let rows: Vec<IndexRow> = sqlx::query_as(safe(plan::job_indexes(boss.schema())))
        .bind(scope)
        .fetch_all(boss.pool())
        .await?;
    Ok(rows.into_iter().map(index_bloat).collect())
}

async fn leftover_names(boss: &PgBoss, any_owner: bool) -> Result<Vec<String>, Error> {
    sqlx::query_scalar(safe(plan::reindex_leftovers(
        boss.schema(),
        any_owner,
    )))
    .bind(Option::<Vec<String>>::None)
    .fetch_all(boss.pool())
    .await
    .map_err(Error::from)
}

/// Drops invalid stubs of interrupted rebuilds. Best effort: a failure here must not stop the
/// rebuilds, whose own `IF EXISTS` covers the common case.
async fn drop_leftovers(boss: &PgBoss) -> Vec<String> {
    let names = match leftover_names(boss, false).await {
        Ok(names) => names,
        Err(error) => {
            tracing::error!(%error, "listing reindex leftovers failed");
            return Vec::new();
        }
    };
    let mut dropped = Vec::new();
    for name in names {
        match execute_ddl(
            boss,
            plan::drop_index_concurrently(boss.schema(), &name),
        )
        .await
        {
            Ok(()) => dropped.push(name),
            Err(error) => {
                tracing::error!(%error, index = %name, "dropping a reindex leftover failed")
            }
        }
    }
    dropped
}

/// Runs a statement that must not be inside a transaction block, over the simple protocol.
async fn execute_ddl(boss: &PgBoss, sql: String) -> Result<(), sqlx::Error> {
    sqlx::raw_sql(safe(sql))
        .execute(boss.pool())
        .await
        .map(drop)
}

fn is_in_transaction(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|database| database.code())
        .is_some_and(|code| code == IN_TRANSACTION_ERROR)
}

async fn warn_bloat(
    boss: &PgBoss,
    bloated: &[IndexBloat],
    rebuilt: &[String],
    failed: &[(String, String)],
    rebuilding: bool,
) {
    let failures: BTreeMap<&str, &str> = failed
        .iter()
        .map(|(name, error)| (name.as_str(), error.as_str()))
        .collect();
    let still_bloated: Vec<&IndexBloat> = bloated
        .iter()
        .filter(|index| !rebuilt.contains(&index.name))
        .collect();
    let nurse = boss.nurse();
    let fresh = nurse.newly_bloated(
        still_bloated
            .iter()
            .map(|index| index.name.clone())
            .collect(),
    );
    let unavailable = nurse.unavailable();
    for index in still_bloated
        .into_iter()
        .filter(|index| fresh.contains(&index.name))
    {
        let reason = failures
            .get(index.name.as_str())
            .map(|error| error.to_string())
            .or_else(|| {
                (!index.owned).then(|| "the connected role does not own the index".to_string())
            })
            .or_else(|| unavailable.clone())
            .unwrap_or_else(|| match rebuilding {
                false => "automatic reindexing is disabled".to_string(),
                true => "the index is larger than max_index_bytes".to_string(),
            });
        let message = format!(
            "Warning: index \"{}\" is bloated ({} MB across {} pages for ~{} live entries) and was not rebuilt: {reason}. See get_reindex_commands()",
            index.name,
            (index.bytes as f64 / 1024.0 / 1024.0).round(),
            index.pages,
            index.entries,
        );
        let data = serde_json::json!({
            "name": index.name,
            "table": index.table,
            "pages": index.pages,
            "entries": index.entries,
            "bytes": index.bytes,
            "owned": index.owned,
        });
        boss.raise_warning(WarningType::IndexBloat, &message, data)
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_intervals_and_a_configured_force() {
        let config = |options, interval| ReindexConfig { options, interval };
        assert!(
            config(
                Some(ReindexOptions::default()),
                MAX_INTERVAL
            )
            .validate()
            .is_ok()
        );
        assert!(config(None, Duration::from_millis(10)).validate().is_err());
        assert!(
            config(
                None,
                MAX_INTERVAL + Duration::from_secs(1)
            )
            .validate()
            .is_err()
        );
        let forced = ReindexOptions::builder().force(true).build().ok();
        assert!(config(forced, MAX_INTERVAL).validate().is_err());
    }

    #[test]
    fn warns_once_per_standing_bloat() {
        let nurse = Nurse::new(ReindexConfig::default());
        let set = |names: &[&str]| {
            names
                .iter()
                .map(|name| name.to_string())
                .collect::<HashSet<_>>()
        };
        assert_eq!(
            nurse.newly_bloated(set(&["a", "b"])),
            set(&["a", "b"])
        );
        assert_eq!(
            nurse.newly_bloated(set(&["a", "b"])),
            set(&[])
        );
        assert_eq!(
            nurse.newly_bloated(set(&["b"])),
            set(&[])
        );
        assert_eq!(
            nurse.newly_bloated(set(&["a", "b"])),
            set(&["a"])
        );
    }

    #[test]
    fn detection_only_passes_are_throttled_locally() {
        let nurse = Nurse::new(ReindexConfig::default());
        assert!(nurse.take_detection_window());
        assert!(!nurse.take_detection_window());
    }
}

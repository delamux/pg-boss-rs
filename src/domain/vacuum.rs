//! Vacuum health: whether the garbage the job tables produce is being reclaimed, and when it is
//! not, why. Pure decisions over what the catalogs report; the supervisor reads and warns.

use std::collections::HashMap;

use serde::Deserialize;

use super::Timestamp;

/// Opening of the warning for a horizon pinned by some holder.
pub(crate) const XMIN_HORIZON_MESSAGE: &str =
    "Warning: the database transaction horizon is pinned, so completed jobs cannot be cleaned up";
/// Opening of the warning for a job table nothing vacuums.
pub(crate) const AUTOVACUUM_DISABLED_MESSAGE: &str =
    "Warning: autovacuum is disabled, so nothing is reclaiming completed jobs";
/// Opening of the warning for a deferred stats refresh.
pub(crate) const MONITOR_BACKOFF_MESSAGE: &str = "Warning: queue monitoring spent long enough scanning the job table to risk holding back autovacuum, so the next stats refresh is deferred";
/// Warning raised once when the role can read no horizon source.
pub(crate) const XMIN_UNREADABLE_MESSAGE: &str =
    "Unable to read the transaction horizon; the xmin_horizon check is disabled for this instance.";

/// The application name pg-boss gives the pools it opens, alone or as `pgboss:<id>`.
const PGBOSS_APPLICATION_NAME: &str = "pgboss";

/// One job table's dead-tuple accounting, as `pg_stat_user_tables` and its settings report it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TableStats {
    pub(crate) name: String,
    pub(crate) live_tuples: i64,
    pub(crate) dead_tuples: i64,
    /// The latest vacuum, manual or auto; `None` when never vacuumed.
    pub(crate) last_vacuum: Option<Timestamp>,
    pub(crate) vacuum_age_seconds: Option<i64>,
    pub(crate) threshold: i64,
    pub(crate) scale_factor: f64,
    pub(crate) autovacuum_enabled: bool,
}

impl TableStats {
    /// Dead tuples past which Postgres itself would vacuum the table.
    pub(crate) fn budget(&self) -> f64 {
        self.threshold as f64 + self.scale_factor * self.live_tuples as f64
    }
}

/// A table over budget on two passes in a row, with what the second pass saw.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Garbage {
    pub(crate) name: String,
    pub(crate) live_tuples: i64,
    pub(crate) dead_tuples: i64,
    pub(crate) budget: f64,
    pub(crate) vacuum_age_seconds: Option<i64>,
    pub(crate) last_vacuum: Option<Timestamp>,
}

/// What one pass found: tables a vacuum ran on and left as dirty, and tables nothing vacuumed.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Diagnosis {
    pub(crate) stuck: Vec<Garbage>,
    pub(crate) unvacuumed: Vec<Garbage>,
}

/// Evidence carried between passes, and the latches that keep a standing condition to one warning.
#[derive(Debug, Default)]
pub(crate) struct VacuumWatch {
    evidence: HashMap<String, (i64, Option<Timestamp>)>,
    warned_xmin: bool,
    warned_autovacuum: bool,
    /// The horizon sources this role can read, once a read failed and they were narrowed.
    readable: Option<Vec<XminSource>>,
}

impl VacuumWatch {
    /// Compares this pass's tables with the last pass's. A table needs two observations over
    /// budget before it counts, so the first pass after a problem starts never warns.
    pub(crate) fn observe(&mut self, rows: &[TableStats]) -> Diagnosis {
        self.evidence
            .retain(|name, _| rows.iter().any(|row| &row.name == name));
        let mut diagnosis = Diagnosis::default();
        let (mut vacuumed_over, mut disabled_over) = (false, false);
        for row in rows {
            let budget = row.budget();
            let last_vacuum = row.last_vacuum;
            if row.dead_tuples as f64 <= budget {
                self.evidence.remove(&row.name);
                continue;
            }
            if row.autovacuum_enabled {
                vacuumed_over = true
            } else {
                disabled_over = true
            }
            let previous = self.evidence.insert(
                row.name.clone(),
                (row.dead_tuples, last_vacuum),
            );
            let Some((previous_dead, previous_vacuum)) = previous else {
                continue;
            };
            let garbage = Garbage {
                name: row.name.clone(),
                live_tuples: row.live_tuples,
                dead_tuples: row.dead_tuples,
                budget,
                vacuum_age_seconds: row.vacuum_age_seconds,
                last_vacuum,
            };
            if !row.autovacuum_enabled {
                if last_vacuum == previous_vacuum && row.dead_tuples > previous_dead {
                    diagnosis.unvacuumed.push(garbage);
                }
            } else if last_vacuum > previous_vacuum && row.dead_tuples >= previous_dead {
                diagnosis.stuck.push(garbage);
            }
        }
        self.warned_xmin &= vacuumed_over;
        self.warned_autovacuum &= disabled_over;
        diagnosis
    }

    /// The table to warn about for autovacuum being off, once per episode.
    pub(crate) fn autovacuum_warning<'a>(
        &mut self,
        unvacuumed: &'a [Garbage],
    ) -> Option<&'a Garbage> {
        let worst = worst(unvacuumed).filter(|_| !self.warned_autovacuum)?;
        self.warned_autovacuum = true;
        Some(worst)
    }

    /// Whether the horizon warning was already given this episode.
    pub(crate) fn xmin_warned(&self) -> bool {
        self.warned_xmin
    }

    pub(crate) fn mark_xmin_warned(&mut self) {
        self.warned_xmin = true;
    }

    /// The sources to ask for: every one until a read failed, then the ones that proved readable.
    pub(crate) fn sources(&self) -> Vec<XminSource> {
        self.readable
            .clone()
            .unwrap_or_else(|| XminSource::ALL.to_vec())
    }

    pub(crate) fn narrow_to(&mut self, readable: Vec<XminSource>) {
        self.readable = Some(readable);
    }
}

/// The table with the most dead tuples; the first of them on a tie.
pub(crate) fn worst(tables: &[Garbage]) -> Option<&Garbage> {
    // max_by_key keeps the last of equal maxima, so the scan runs backwards to keep the first.
    tables.iter().rev().max_by_key(|table| table.dead_tuples)
}

/// Something that can hold the MVCC horizon back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum XminSource {
    Backends,
    Slots,
    SlotsCatalog,
    Standbys,
    Prepared,
}

impl XminSource {
    pub(crate) const ALL: [Self; 5] = [
        Self::Backends,
        Self::Slots,
        Self::SlotsCatalog,
        Self::Standbys,
        Self::Prepared,
    ];

    /// The name pg-boss reports the source by, and the query's column for it.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Backends => "backends",
            Self::Slots => "slots",
            Self::SlotsCatalog => "slotsCatalog",
            Self::Standbys => "standbys",
            Self::Prepared => "prepared",
        }
    }

    /// The holder class, phrased so an operator knows where to look.
    pub(crate) fn holder_class(self) -> &'static str {
        match self {
            Self::Backends => "a backend holding an open transaction",
            Self::Slots => "a replication slot",
            Self::SlotsCatalog => "a replication slot (catalog xmin)",
            Self::Standbys => "a standby with hot_standby_feedback enabled",
            Self::Prepared => "a prepared transaction",
        }
    }
}

/// The oldest backend holding the horizon, as far as this role may see it.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct BackendHolder {
    pub(crate) pid: i32,
    pub(crate) application_name: Option<String>,
    pub(crate) user_name: Option<String>,
    pub(crate) state: Option<String>,
    pub(crate) xact_seconds: Option<i64>,
}

/// How far behind the horizon is, per source, in transactions, with who is holding it.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct XminHorizon {
    pub(crate) ages: Vec<(XminSource, Option<i64>)>,
    pub(crate) oldest_transaction_seconds: Option<i64>,
    pub(crate) backend_holder: Option<BackendHolder>,
    pub(crate) opaque_backends: i64,
    pub(crate) self_application_name: Option<String>,
}

impl XminHorizon {
    /// The widest holder: the horizon is pinned to the oldest of them; the first on a tie.
    pub(crate) fn holder(&self) -> Option<(XminSource, i64)> {
        // max_by_key keeps the last of equal maxima, so the scan runs backwards to keep the first.
        self.ages
            .iter()
            .rev()
            .filter_map(|(source, age)| age.map(|age| (*source, age)))
            .max_by_key(|(_, age)| *age)
    }

    /// The backend named as holder, when the holder is a backend the role could see.
    pub(crate) fn backend(&self, source: XminSource) -> Option<&BackendHolder> {
        self.backend_holder
            .as_ref()
            .filter(|_| source == XminSource::Backends)
    }

    /// Names the holder as specifically as the catalog allowed.
    pub(crate) fn describe(&self, source: XminSource) -> String {
        let Some(holder) = self.backend(source) else {
            return source.holder_class().to_string();
        };
        let app = holder
            .application_name
            .as_deref()
            .filter(|name| !name.is_empty());
        let where_ = [
            app.map(|app| format!("application_name '{app}'")),
            holder.user_name.as_ref().map(|user| format!("role {user}")),
            Some(format!("pid {}", holder.pid)),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(", ");
        let open = match holder.xact_seconds {
            Some(seconds) => format!("for {seconds}s"),
            None => "for an unreadable length of time".to_string(),
        };
        let own = self.self_application_name.as_deref();
        let who = match app {
            None => "a backend with no application_name",
            Some(app) if Some(app) == own => "this application's own connection",
            Some(app) if is_pgboss_holder(Some(app), own) => {
                "another pg-boss instance's connection"
            }
            Some(_) => "another application",
        };
        format!("{who} ({where_}) has held a transaction open {open}")
    }
}

fn is_pgboss_name(name: Option<&str>) -> bool {
    name.is_some_and(|name| {
        name == PGBOSS_APPLICATION_NAME
            || name
                .strip_prefix(PGBOSS_APPLICATION_NAME)
                .is_some_and(|rest| rest.starts_with(':'))
    })
}

/// Whether a backend's application name says it is pg-boss, as this connection is.
pub(crate) fn is_pgboss_holder(app: Option<&str>, own: Option<&str>) -> bool {
    match app.filter(|app| !app.is_empty()) {
        None => false,
        Some(app) if Some(app) == own => true,
        Some(app) => is_pgboss_name(Some(app)) && is_pgboss_name(own),
    }
}

/// The autovacuum disabled warning's message.
pub(crate) fn autovacuum_disabled_message(worst: &Garbage) -> String {
    let since = match worst.vacuum_age_seconds {
        Some(age) => format!("was last vacuumed {age}s ago"),
        None => "has never been vacuumed".to_string(),
    };
    format!(
        "{AUTOVACUUM_DISABLED_MESSAGE}: {} has autovacuum_enabled = false, holds {} dead rows and is still growing, and {since} (Postgres would vacuum this table at {})",
        worst.name,
        worst.dead_tuples,
        worst.budget.round()
    )
}

/// The horizon warning's message.
pub(crate) fn xmin_horizon_message(
    horizon: &XminHorizon,
    source: XminSource,
    age: i64,
    worst: &Garbage,
) -> String {
    let opaque = match (
        horizon.opaque_backends,
        horizon.backend(source),
    ) {
        (count, None) if count > 0 => format!(
            " {count} backend(s) could not be inspected by this role; GRANT pg_read_all_stats to name them."
        ),
        _ => String::new(),
    };
    let vacuum_age = match worst.vacuum_age_seconds {
        Some(age) => age.to_string(),
        None => "null".to_string(),
    };
    format!(
        "{XMIN_HORIZON_MESSAGE}: {}, holding it {age} transactions back. {} has {} dead rows that a vacuum {vacuum_age}s ago could not reclaim (Postgres vacuums this table at {}).{opaque}",
        horizon.describe(source),
        worst.name,
        worst.dead_tuples,
        worst.budget.round()
    )
}

/// The monitor backoff warning's message.
pub(crate) fn monitor_backoff_message(elapsed_seconds: f64, naptime_seconds: f64) -> String {
    format!(
        "{MONITOR_BACKOFF_MESSAGE}: {elapsed_seconds:.1}s of aggregate against an autovacuum_naptime of {naptime_seconds}s. Shrink the job table (retention, delete_after) or partition its busiest queues."
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(name: &str, dead: i64, vacuumed_at_millis: Option<i64>, enabled: bool) -> TableStats {
        let last_vacuum =
            vacuumed_at_millis.map(|millis| Timestamp::from_unix_millis(millis).unwrap());
        TableStats {
            name: name.to_string(),
            live_tuples: 100,
            dead_tuples: dead,
            last_vacuum,
            vacuum_age_seconds: last_vacuum.map(|_| 5),
            threshold: 50,
            scale_factor: 0.2,
            autovacuum_enabled: enabled,
        }
    }

    fn garbage(name: &str, dead: i64) -> Garbage {
        Garbage {
            name: name.to_string(),
            live_tuples: 0,
            dead_tuples: dead,
            budget: 0.0,
            vacuum_age_seconds: None,
            last_vacuum: None,
        }
    }

    #[test]
    fn the_worst_table_is_the_first_with_the_most_dead_tuples() {
        let tables = [
            garbage("a", 5),
            garbage("b", 9),
            garbage("c", 9),
            garbage("d", 1),
        ];
        assert_eq!(
            worst(&tables).map(|table| table.name.as_str()),
            Some("b")
        );
        assert!(worst(&[]).is_none());
    }

    #[test]
    fn the_holder_is_the_first_source_with_the_oldest_horizon() {
        let horizon = XminHorizon {
            ages: vec![
                (XminSource::Backends, Some(3)),
                (XminSource::Slots, None),
                (XminSource::Standbys, Some(7)),
                (XminSource::Prepared, Some(7)),
            ],
            ..XminHorizon::default()
        };
        assert_eq!(
            horizon.holder(),
            Some((XminSource::Standbys, 7))
        );
    }

    #[test]
    fn the_budget_is_what_postgres_would_vacuum_at() {
        assert_eq!(
            table("job", 0, None, true).budget(),
            70.0
        );
    }

    #[test]
    fn growing_garbage_with_autovacuum_off_warns_once_from_the_second_pass() {
        let mut watch = VacuumWatch::default();
        assert_eq!(
            watch.observe(&[table("job", 100, None, false)]),
            Diagnosis::default()
        );
        let second = watch.observe(&[table("job", 120, None, false)]);
        assert_eq!(second.unvacuumed.len(), 1);
        assert!(watch.autovacuum_warning(&second.unvacuumed).is_some());
        let third = watch.observe(&[table("job", 140, None, false)]);
        assert!(watch.autovacuum_warning(&third.unvacuumed).is_none());
        watch.observe(&[table("job", 10, None, false)]);
        watch.observe(&[table("job", 100, None, false)]);
        let again = watch.observe(&[table("job", 130, None, false)]);
        assert!(watch.autovacuum_warning(&again.unvacuumed).is_some());
    }

    #[test]
    fn a_manual_vacuum_keeps_a_disabled_table_quiet() {
        let mut watch = VacuumWatch::default();
        watch.observe(&[table("job", 100, Some(1), false)]);
        let second = watch.observe(&[table("job", 120, Some(2), false)]);
        assert!(second.unvacuumed.is_empty());
    }

    #[test]
    fn a_vacuum_that_reclaims_nothing_is_stuck() {
        let mut watch = VacuumWatch::default();
        watch.observe(&[table("job", 100, Some(1), true)]);
        let second = watch.observe(&[table("job", 100, Some(2), true)]);
        assert_eq!(second.stuck.len(), 1);
        let reclaimed = watch.observe(&[table("job", 90, Some(3), true)]);
        assert!(reclaimed.stuck.is_empty());
    }

    #[test]
    fn the_widest_holder_is_named() {
        let horizon = XminHorizon {
            ages: vec![
                (XminSource::Backends, Some(10)),
                (XminSource::Slots, Some(40)),
                (XminSource::Prepared, None),
            ],
            ..XminHorizon::default()
        };
        assert_eq!(
            horizon.holder(),
            Some((XminSource::Slots, 40))
        );
        assert_eq!(
            horizon.describe(XminSource::Slots),
            "a replication slot"
        );
        assert_eq!(XminHorizon::default().holder(), None);
    }

    #[test]
    fn a_backend_holder_is_described_against_this_connection() {
        let horizon = |app: Option<&str>| XminHorizon {
            backend_holder: Some(BackendHolder {
                pid: 7,
                application_name: app.map(String::from),
                user_name: Some("app".into()),
                state: None,
                xact_seconds: Some(30),
            }),
            self_application_name: Some("pgboss:1".into()),
            ..XminHorizon::default()
        };
        assert_eq!(
            horizon(Some("report")).describe(XminSource::Backends),
            "another application (application_name 'report', role app, pid 7) has held a transaction open for 30s"
        );
        assert!(
            horizon(Some("pgboss"))
                .describe(XminSource::Backends)
                .starts_with("another pg-boss instance's connection")
        );
        assert!(
            horizon(Some("pgboss:1"))
                .describe(XminSource::Backends)
                .starts_with("this application's own connection")
        );
        assert!(
            horizon(None)
                .describe(XminSource::Backends)
                .starts_with("a backend with no application_name (role app, pid 7)")
        );
    }

    #[test]
    fn pgboss_names_are_recognised_on_both_sides() {
        assert!(is_pgboss_holder(
            Some("pgboss"),
            Some("pgboss:abc")
        ));
        assert!(!is_pgboss_holder(
            Some("pgbossx"),
            Some("pgboss")
        ));
        assert!(!is_pgboss_holder(None, Some("pgboss")));
        assert!(is_pgboss_holder(
            Some("app"),
            Some("app")
        ));
    }

    #[test]
    fn messages_read_like_upstream() {
        let worst = Garbage {
            name: "job".into(),
            live_tuples: 100,
            dead_tuples: 500,
            budget: 70.4,
            vacuum_age_seconds: None,
            last_vacuum: None,
        };
        assert_eq!(
            autovacuum_disabled_message(&worst),
            "Warning: autovacuum is disabled, so nothing is reclaiming completed jobs: job has autovacuum_enabled = false, holds 500 dead rows and is still growing, and has never been vacuumed (Postgres would vacuum this table at 70)"
        );
        assert!(
            monitor_backoff_message(7.31, 60.0)
                .contains("7.3s of aggregate against an autovacuum_naptime of 60s")
        );
    }
}

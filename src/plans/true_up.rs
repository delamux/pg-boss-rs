//! The true-up of recorded throughput (upstream `trueUpQueueStats`): jobs that committed after
//! the pass that counted their window are added back onto the snapshots that missed them.
//!
//! A snapshot's window is rebuilt from the snapshots themselves: it runs from the previous
//! snapshot's `delta_on` to its own. Only windows younger than the horizon are revised, from an
//! anchor `h` per queue: the newest snapshot at least a horizon old, or one that started a window
//! afresh (null `delta_seconds`), and never earlier than the queue's retention, since a recount
//! only sees rows that still exist.

use super::sql::{COMPLETED, FAILED};
use crate::domain::SchemaName;

/// How far back windows may still be revised.
pub(crate) const TRUE_UP_HORIZON_SECONDS: u64 = 60 * 60;

/// A snapshot `s` the anchor may sit on.
fn anchor_rule(schema: &SchemaName, horizon: u64) -> String {
    format!(
        "s.delta_on <= {schema}.job_now() - interval '{horizon} seconds' OR s.delta_seconds IS NULL"
    )
}

/// A snapshot `s` whose window ends inside the retention of queue row `queue`.
fn retention_floor(schema: &SchemaName, queue: &str) -> String {
    format!(
        "s.delta_on >= {schema}.job_now() - (CASE WHEN {queue}.deletion_seconds > 0 AND {queue}.deletion_seconds < {queue}.retention_seconds
        THEN {queue}.deletion_seconds ELSE {queue}.retention_seconds END) * interval '1s'"
    )
}

/// The anchor from the horizon rule `b` and the retention floor `f`, whichever is later; null
/// when no window ends inside the retention.
fn anchor_at(b: &str, f: &str) -> String {
    format!("CASE WHEN {f} IS NULL OR {f} > {b} THEN {f} ELSE {b} END")
}

/// The snapshots `s` a true-up looks at.
fn reach(schema: &SchemaName, horizon: u64) -> String {
    format!(
        "s.captured_on >= {schema}.job_now() - interval '{} seconds' AND s.delta_on IS NOT NULL",
        2 * horizon
    )
}

/// Lateral joins on queue row `queue` adding, per queue, the anchor `tu_anchor.h`, the newest
/// window end `tu_top.top`, and what the windows between them recorded, `tu_top.settled`.
fn settled_windows(schema: &SchemaName, queue: &str, horizon: u64) -> String {
    let anchor = anchor_at("x.b", "x.f");
    let rule = anchor_rule(schema, horizon);
    let floor = retention_floor(schema, queue);
    let reach = reach(schema, horizon);
    format!(
        "LEFT JOIN LATERAL (
          SELECT {anchor} AS h
          FROM (
            SELECT COALESCE(max(s.delta_on) FILTER (WHERE {rule}), min(s.delta_on)) AS b,
              min(s.delta_on) FILTER (WHERE {floor}) AS f
            FROM {schema}.queue_stats s
            WHERE s.name = {queue}.name AND {reach}
          ) x
        ) tu_anchor ON true
        LEFT JOIN LATERAL (
          SELECT max(s.delta_on) AS top,
            sum(s.created_delta + s.completed_delta + s.failed_delta) AS settled
          FROM {schema}.queue_stats s
          WHERE s.name = {queue}.name AND {reach} AND s.delta_on > tu_anchor.h
        ) tu_top ON true"
    )
}

/// Lateral join on `n.name` adding `true_up.late`: whether the jobs recounted across the recorded
/// windows outnumber what those snapshots hold, so something committed after its window was
/// counted. Three filtered counts on the monitor's own pass.
pub(crate) fn late_commits_join(schema: &SchemaName, table: &str, horizon: u64) -> String {
    let windows = settled_windows(schema, "tq", horizon);
    format!(
        "LEFT JOIN LATERAL (
        SELECT COALESCE(
            (SELECT count(*) FROM {schema}.{table} j
              WHERE j.name = tq.name AND j.created_on >= tu_anchor.h AND j.created_on < tu_top.top)
            + (SELECT count(*) FROM {schema}.{table} j
              WHERE j.name = tq.name AND j.completed_on >= tu_anchor.h AND j.completed_on < tu_top.top
                AND j.state IN ({COMPLETED}, {FAILED}))
            > tu_top.settled,
          false) AS late
        FROM {schema}.queue tq
        {windows}
        WHERE tq.name = n.name
      ) true_up ON true"
    )
}

/// `$1` queue names. Raises the counters of the recent snapshots that fell short of a recount of
/// their windows, and returns how many it raised. Counters only rise: retention and deletion
/// remove rows a window already counted. Each job is placed in its window by `width_bucket` over
/// the window ends `[h, end1, end2, ...]`.
pub(crate) fn true_up_queue_stats(schema: &SchemaName, table: &str, horizon: u64) -> String {
    let anchor = anchor_at("x.b", "x.f");
    let rule = anchor_rule(schema, horizon);
    let floor = retention_floor(schema, "q");
    let reach = reach(schema, horizon);
    format!(
        "WITH windows AS (
      SELECT x.id, x.captured_on, x.name, x.delta_on, {anchor} AS h
      FROM (
        SELECT s.id, s.captured_on, s.name, s.delta_on,
          COALESCE(
            max(CASE WHEN {rule} THEN s.delta_on END) OVER (PARTITION BY s.name),
            min(s.delta_on) OVER (PARTITION BY s.name)
          ) AS b,
          min(CASE WHEN {floor} THEN s.delta_on END) OVER (PARTITION BY s.name) AS f
        FROM {schema}.queue_stats s
        JOIN {schema}.queue q ON q.name = s.name
        WHERE s.name = ANY($1::text[]) AND {reach}
      ) x
    ),
    win AS (
      SELECT w.*, row_number() OVER (PARTITION BY w.name ORDER BY w.delta_on, w.captured_on) AS i
      FROM windows w
      WHERE w.delta_on > w.h
    ),
    th AS (
      SELECT w.name, w.h, array_prepend(w.h, array_agg(w.delta_on ORDER BY w.i)) AS t
      FROM win w
      GROUP BY w.name, w.h
    ),
    binned AS (
      SELECT j.name, width_bucket(j.created_on, th.t) AS cb, NULL::int AS fb, j.state
      FROM th
      JOIN {schema}.{table} j ON j.name = th.name AND j.created_on >= th.h
      UNION ALL
      SELECT j.name, NULL::int AS cb, width_bucket(j.completed_on, th.t) AS fb, j.state
      FROM th
      JOIN {schema}.{table} j ON j.name = th.name AND j.completed_on >= th.h
      WHERE j.state IN ({COMPLETED}, {FAILED})
    ),
    grouped AS (
      SELECT name, cb, fb, state, count(*)::int AS n
      FROM binned
      WHERE cb IS NOT NULL OR fb IS NOT NULL
      GROUP BY 1, 2, 3, 4
    ),
    counted AS (
      SELECT name, cb AS i, sum(n)::int AS created, 0 AS completed, 0 AS failed
      FROM grouped WHERE cb IS NOT NULL GROUP BY 1, 2
      UNION ALL
      SELECT name, fb AS i, 0,
        COALESCE(sum(n) FILTER (WHERE state = {COMPLETED}), 0)::int,
        COALESCE(sum(n) FILTER (WHERE state = {FAILED}), 0)::int
      FROM grouped WHERE fb IS NOT NULL GROUP BY 1, 2
    ),
    recount AS (
      SELECT w.id, w.captured_on,
        sum(c.created)::int AS created, sum(c.completed)::int AS completed, sum(c.failed)::int AS failed
      FROM win w
      JOIN counted c ON c.name = w.name AND c.i = w.i
      GROUP BY w.id, w.captured_on
    ),
    raised AS (
      UPDATE {schema}.queue_stats s SET
        created_delta = GREATEST(s.created_delta, r.created),
        completed_delta = GREATEST(s.completed_delta, r.completed),
        failed_delta = GREATEST(s.failed_delta, r.failed)
      FROM recount r
      WHERE s.id = r.id AND s.captured_on = r.captured_on
        AND (r.created > s.created_delta OR r.completed > s.completed_delta OR r.failed > s.failed_delta)
      RETURNING s.id
    )
    SELECT count(*)::int FROM raised"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema() -> SchemaName {
        SchemaName::try_from("pgboss").unwrap()
    }

    #[test]
    fn the_anchor_takes_the_later_of_horizon_and_retention() {
        assert_eq!(
            anchor_at("x.b", "x.f"),
            "CASE WHEN x.f IS NULL OR x.f > x.b THEN x.f ELSE x.b END"
        );
    }

    #[test]
    fn the_reach_is_twice_the_horizon() {
        assert!(reach(&schema(), 3600).contains("interval '7200 seconds'"));
    }

    #[test]
    fn the_check_and_the_fix_share_the_anchor_rule() {
        let rule = anchor_rule(&schema(), TRUE_UP_HORIZON_SECONDS);
        assert!(
            late_commits_join(
                &schema(),
                "job_common",
                TRUE_UP_HORIZON_SECONDS
            )
            .contains(&rule)
        );
        assert!(
            true_up_queue_stats(
                &schema(),
                "job_common",
                TRUE_UP_HORIZON_SECONDS
            )
            .contains(&rule)
        );
    }

    #[test]
    fn counters_only_rise() {
        let sql = true_up_queue_stats(
            &schema(),
            "job_common",
            TRUE_UP_HORIZON_SECONDS,
        );
        assert!(sql.contains("created_delta = GREATEST(s.created_delta, r.created)"));
        assert!(sql.contains("width_bucket(j.completed_on, th.t)"));
    }
}

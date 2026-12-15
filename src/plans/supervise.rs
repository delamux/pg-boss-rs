use super::{
    jobs::{FailMode, fail_body},
    sql::{ACTIVE, COMPLETED, CREATED, FAILED, RETAINED_STATES, RETRY, SINGLETON, STATELY},
    stats::{
        StatsPass, THROUGHPUT_COLUMNS, reading_columns, throughput_assignments, throughput_join,
    },
    true_up::{TRUE_UP_HORIZON_SECONDS, late_commits_join},
};
use crate::domain::SchemaName;

/// Jobs failed by one expiry statement; the sweep repeats while a batch comes back full.
pub(crate) const EXPIRY_BATCH_SIZE: i64 = 1000;
/// Completions younger than this are left for the next pass, so commits still in flight are counted.
pub(crate) const DELTA_LAG_SECONDS: i64 = 10;
/// Queues handled per monitor or maintenance statement.
pub(crate) const QUEUE_CHUNK: usize = 100;
/// Jobs deleted per maintenance statement.
pub(crate) const DELETION_BATCH_SIZE: i32 = 10_000;
/// Dependency rows covered per cleanup statement.
pub(crate) const DEPENDENCY_CLEANUP_BATCH_SIZE: i32 = 10_000;
/// Readiness samples kept per queue.
const READY_HISTORY_LENGTH: u32 = 60;
const NIL_UUID: &str = "00000000-0000-0000-0000-000000000000";
const MAX_UUID: &str = "ffffffff-ffff-ffff-ffff-ffffffffffff";

pub(crate) const QUEUE_STATS_LOCK: &str = "queue-stats";

/// Why the supervisor fails an active job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Expiry {
    Timeout,
    Heartbeat,
}

impl Expiry {
    pub(crate) const ALL: [Expiry; 2] = [Expiry::Timeout, Expiry::Heartbeat];

    pub(crate) fn lock_key(self, table: &str) -> String {
        match self {
            Expiry::Timeout => format!("{table}failJobsByTimeout"),
            Expiry::Heartbeat => format!("{table}failJobsByHeartbeat"),
        }
    }

    fn predicate(self, schema: &SchemaName) -> String {
        let lapsed = match self {
            Expiry::Timeout => {
                format!("(started_on + expire_seconds * interval '1s') < {schema}.job_now()")
            }
            Expiry::Heartbeat => format!(
                "heartbeat_seconds IS NOT NULL AND (heartbeat_on + heartbeat_seconds * interval '1s') < {schema}.job_now()"
            ),
        };
        format!("state = {ACTIVE} AND {lapsed} AND name = ANY($1::text[])")
    }

    fn message(self) -> &'static str {
        match self {
            Expiry::Timeout => "job timed out",
            Expiry::Heartbeat => "job heartbeat timeout",
        }
    }
}

/// `$1` queue names, `$2` interval seconds. Claims the queues whose monitor is due.
pub(crate) fn claim_monitor(schema: &SchemaName) -> String {
    format!(
        "WITH due AS (
      SELECT name
      FROM {schema}.queue
      WHERE name = ANY($1::text[])
        AND EXTRACT(EPOCH FROM ({schema}.job_now() - COALESCE(monitor_claim_on, monitor_on, {schema}.job_now() - interval '1 week'))) >= $2::float8
      ORDER BY name FOR NO KEY UPDATE SKIP LOCKED
    )
    UPDATE {schema}.queue
    SET monitor_claim_on = {schema}.job_now()
    FROM due
    WHERE queue.name = due.name
    RETURNING queue.name,
      NOT EXISTS (SELECT 1 FROM {schema}.version WHERE monitor_backoff_on > {schema}.job_now()) AS refresh_stats"
    )
}

/// `$1` queue names. Gives back monitor claims a pass could not use.
pub(crate) fn release_monitor(schema: &SchemaName) -> String {
    format!(
        "UPDATE {schema}.queue SET monitor_claim_on = NULL
    WHERE name = ANY($1::text[])"
    )
}

/// `$1` queue names. Recounts the jobs of each queue and caches the counts on its row. A monitor
/// pass returns each queue's backlog and warning threshold; a refresh returns the fresh reading.
pub(crate) fn cache_queue_stats(schema: &SchemaName, table: &str, pass: StatsPass) -> String {
    let lagged = format!("({schema}.job_now() - interval '{DELTA_LAG_SECONDS} seconds')");
    let (throughput_columns, throughput_from, throughput_set) = match pass {
        StatsPass::Throughput { reset_seconds } => (
            format!(
                ",\n        {THROUGHPUT_COLUMNS},\n        COALESCE(true_up.late, false) AS late"
            ),
            format!(
                "{}\n      {}",
                throughput_join(schema, table, reset_seconds),
                late_commits_join(schema, table, TRUE_UP_HORIZON_SECONDS),
            ),
            throughput_assignments().to_string(),
        ),
        StatsPass::Monitor | StatsPass::Refresh => Default::default(),
    };
    let monitor_tail = match pass {
        StatsPass::Refresh => String::new(),
        StatsPass::Monitor | StatsPass::Throughput { .. } => format!(
            "monitor_claim_on = NULL,
      ready_history = (
        SELECT COALESCE(array_agg(v ORDER BY ord), '{{}}'::int[])
        FROM (
          SELECT v, ord FROM (
            SELECT c.ready AS v, 0::bigint AS ord
            UNION ALL
            SELECT h.v, h.ord FROM unnest(COALESCE(queue.ready_history, '{{}}'::int[])) WITH ORDINALITY AS h(v, ord)
          ) merged
          ORDER BY ord
          LIMIT {READY_HISTORY_LENGTH}
        ) capped
      ),"
        ),
    };
    let returning = match pass {
        StatsPass::Refresh => reading_columns("queue.monitor_on", "0::float8", "false"),
        StatsPass::Monitor => {
            "queue.name, queue.queued_count, queue.warning_queued, false AS late".to_string()
        }
        StatsPass::Throughput { .. } => {
            "queue.name, queue.queued_count, queue.warning_queued, c.late".to_string()
        }
    };
    format!(
        "WITH stats AS (
      SELECT
        n.name,
        COALESCE(live.deferred, 0) AS deferred,
        COALESCE(live.queued, 0) AS queued,
        COALESCE(live.ready, 0) AS ready,
        COALESCE(live.blocked, 0) AS blocked,
        COALESCE(live.active, 0) AS active,
        COALESCE(live.failed, 0) AS failed,
        COALESCE(live.total, 0) AS live,
        since.retained_since,
        since.retained_recent,
        since.retained_from,
        singletons.active_keys{throughput_columns}
      FROM unnest($1::text[]) AS n(name)
      LEFT JOIN (
        SELECT j.name,
          (count(*) FILTER (WHERE j.state < {ACTIVE} AND NOT j.blocked AND j.start_after > {schema}.job_now()))::int AS deferred,
          (count(*) FILTER (WHERE j.state < {ACTIVE} AND j.blocked))::int AS blocked,
          (count(*) FILTER (WHERE j.state < {ACTIVE} AND NOT j.blocked AND j.start_after <= {schema}.job_now()))::int AS ready,
          (count(*) FILTER (WHERE j.state < {ACTIVE}))::int AS queued,
          (count(*) FILTER (WHERE j.state = {ACTIVE}))::int AS active,
          (count(*) FILTER (WHERE j.state = {FAILED}))::int AS failed,
          count(*)::int AS total
        FROM {schema}.{table} j
        WHERE j.name = ANY($1::text[]) AND j.state IN ({CREATED}, {RETRY}, {ACTIVE}, {FAILED})
        GROUP BY 1
      ) live ON live.name = n.name
      LEFT JOIN LATERAL (
        SELECT qr.retained_on AS retained_from,
          (SELECT count(*)::int FROM {schema}.{table} j
            WHERE j.name = qr.name AND j.completed_on > qr.retained_on AND j.completed_on <= {lagged}
              AND {RETAINED_STATES}) AS retained_since,
          (SELECT count(*)::int FROM {schema}.{table} j
            WHERE j.name = qr.name AND j.completed_on > GREATEST(qr.retained_on, {lagged})
              AND j.completed_on <= {schema}.job_now() AND {RETAINED_STATES}) AS retained_recent
        FROM {schema}.queue qr
        WHERE qr.name = n.name
      ) since ON true
      LEFT JOIN (
        SELECT j.name, array_agg(j.singleton_key) AS active_keys
        FROM {schema}.{table} j
        WHERE j.name = ANY($1::text[]) AND j.state = {ACTIVE} AND j.policy IN ({SINGLETON}, {STATELY})
        GROUP BY 1
      ) singletons ON singletons.name = n.name
      {throughput_from}
    ),
    counted AS (
      SELECT s.*, (q.retained_on IS NOT DISTINCT FROM s.retained_from) AS in_step
      FROM stats s
      JOIN {schema}.queue q ON q.name = s.name
    )
    UPDATE {schema}.queue SET
      deferred_count = c.deferred,
      blocked_count = c.blocked,
      queued_count = c.queued,
      ready_count = c.ready,
      active_count = c.active,
      failed_count = c.failed,
      retained_count = CASE WHEN c.in_step THEN queue.retained_count + COALESCE(c.retained_since, 0) ELSE queue.retained_count END,
      retained_on = CASE WHEN c.in_step AND queue.retained_on IS NOT NULL THEN GREATEST(queue.retained_on, {lagged}) ELSE queue.retained_on END,
      total_count = CASE
        WHEN queue.retained_count IS NULL THEN GREATEST(queue.total_count, c.live)
        WHEN c.in_step THEN c.live + queue.retained_count + COALESCE(c.retained_since, 0) + COALESCE(c.retained_recent, 0)
        ELSE queue.total_count
      END,
      singletons_active = c.active_keys,
      {throughput_set}
      {monitor_tail}
      monitor_on = {schema}.job_now()
    FROM counted c
    WHERE queue.name = c.name
    RETURNING {returning}"
    )
}

/// `$1` queue names. Fails at most [`EXPIRY_BATCH_SIZE`] lapsed jobs. Returns how many it picked.
pub(crate) fn expire_jobs(schema: &SchemaName, table: &str, expiry: Expiry) -> String {
    let predicate = expiry.predicate(schema);
    let output = format!(
        "'{{\"value\": {{\"message\": \"{}\"}}}}'::jsonb",
        expiry.message()
    );
    let body = fail_body(
        schema,
        table,
        &format!("{predicate} AND id IN (SELECT id FROM picked)"),
        &output,
        FailMode::Retry,
    );
    format!(
        "WITH picked AS (
      SELECT id FROM {schema}.{table} WHERE {predicate} LIMIT {EXPIRY_BATCH_SIZE}
    ),
    {body}
    SELECT (SELECT count(*) FROM picked)::bigint AS picked"
    )
}

/// `$1` queue names, `$2` interval seconds. Claims the queues whose maintenance is due.
pub(crate) fn claim_maintenance(schema: &SchemaName) -> String {
    format!(
        "WITH due AS (
      SELECT name
      FROM {schema}.queue
      WHERE name = ANY($1::text[])
        AND EXTRACT(EPOCH FROM ({schema}.job_now() - COALESCE(maintain_on, {schema}.job_now() - interval '1 week'))) >= $2::float8
      ORDER BY name FOR NO KEY UPDATE SKIP LOCKED
    )
    UPDATE {schema}.queue
    SET maintain_on = {schema}.job_now()
    FROM due
    WHERE queue.name = due.name
    RETURNING queue.name, queue.maintain_on AS claimed_on"
    )
}

/// `$1` queue names, `$2` claim time. Gives back maintenance claims a pass did not finish.
pub(crate) fn release_maintenance(schema: &SchemaName) -> String {
    format!(
        "UPDATE {schema}.queue SET maintain_on = NULL
    FROM (
      SELECT name FROM {schema}.queue
      WHERE name = ANY($1::text[]) AND maintain_on = $2
      ORDER BY name FOR NO KEY UPDATE SKIP LOCKED
    ) q
    WHERE queue.name = q.name"
    )
}

/// `$1` queue, `$2` walk cursor, `$3` batch size, `$4` retained-before time. Deletes one batch
/// of jobs past their deletion time, and of waiting jobs past their retention.
pub(crate) fn deletion(schema: &SchemaName, table: &str) -> String {
    let after = format!("COALESCE($2::uuid, '{NIL_UUID}'::uuid)");
    let edge = format!("COALESCE((SELECT id FROM edge), '{MAX_UUID}'::uuid)");
    let before = "$4::timestamptz";
    format!(
        "WITH edge AS (
      SELECT id
      FROM {schema}.{table}
      WHERE name = $1 AND id > {after}
      ORDER BY id
      OFFSET $3::int - 1
      LIMIT 1
    ),
    removed AS (
      DELETE FROM {schema}.{table}
      WHERE name = $1 AND id > {after}
        AND id <= {edge}
        AND (
          (deletion_seconds > 0 AND completed_on + deletion_seconds * interval '1s' < {schema}.job_now()
            AND NOT (blocking AND state = {COMPLETED}))
          OR
          (state < {ACTIVE} AND keep_until < {schema}.job_now())
        )
      RETURNING state, completed_on
    )
    SELECT
      (SELECT id FROM edge) AS walk_cursor,
      (SELECT count(*) FROM removed)::bigint AS deleted,
      (SELECT count(*) FROM removed WHERE {RETAINED_STATES}
        AND completed_on <= (SELECT retained_on FROM {schema}.queue WHERE name = $1))::bigint AS deleted_retained,
      ((SELECT count(*) FROM {schema}.{table} WHERE name = $1 AND id > {after} AND id <= {edge}
          AND {RETAINED_STATES} AND completed_on <= {before})
        - (SELECT count(*) FROM removed WHERE {RETAINED_STATES} AND completed_on <= {before}))::bigint AS retained"
    )
}

/// The side of a dependency row a cleanup walk checks: the child job or the parent job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DependencySide {
    Child,
    Parent,
}

impl DependencySide {
    pub(crate) const BOTH: [DependencySide; 2] = [DependencySide::Child, DependencySide::Parent];

    /// Column prefix of this side in `job_dependency`.
    pub(crate) const fn column(self) -> &'static str {
        match self {
            Self::Child => "child",
            Self::Parent => "parent",
        }
    }
}

/// Advisory lock key of the dependency cleanup of a job table.
pub(crate) fn cleanup_dependencies_lock(table: &str) -> String {
    format!("{table}cleanupDependencies")
}

/// `$1` queue, `$2` walk cursor, `$3` batch size. Deletes, among the next batch of dependency
/// rows of the queue on `side`, those whose job on that side no longer exists. Returns the walk
/// cursor, null once the queue is done, and how many rows it removed.
pub(crate) fn cleanup_dependencies(
    schema: &SchemaName,
    table: &str,
    side: DependencySide,
) -> String {
    let side = side.column();
    let after = format!("COALESCE($2::uuid, '{NIL_UUID}'::uuid)");
    let edge = format!("COALESCE((SELECT id FROM edge), '{MAX_UUID}'::uuid)");
    format!(
        "WITH edge AS (
      SELECT {side}_id AS id
      FROM {schema}.job_dependency
      WHERE {side}_name = $1 AND {side}_id > {after}
      ORDER BY {side}_id
      OFFSET $3::int - 1
      LIMIT 1
    ),
    removed AS (
      DELETE FROM {schema}.job_dependency d
      WHERE {side}_name = $1 AND {side}_id > {after}
        AND {side}_id <= {edge}
        AND NOT EXISTS (
          SELECT 1 FROM {schema}.{table} j
          WHERE j.name = $1 AND j.id > {after}
            AND j.id <= {edge}
            AND j.id = d.{side}_id
        )
      RETURNING 1
    )
    SELECT
      (SELECT id FROM edge) AS walk_cursor,
      (SELECT count(*) FROM removed)::bigint AS deleted"
    )
}

/// `$1` queue, `$2` retained count, `$3` retained-before time. Resets the retained count from a
/// full walk.
pub(crate) fn set_retained_count(schema: &SchemaName, table: &str) -> String {
    format!(
        "UPDATE {schema}.queue
    SET retained_count = $2::int,
      retained_on = $3::timestamptz,
      total_count = queued_count + active_count + failed_count + $2::int + (
        SELECT count(*)::int
        FROM {schema}.{table} j
        WHERE j.name = $1
          AND j.completed_on > $3::timestamptz
          AND j.completed_on <= {schema}.job_now()
          AND {RETAINED_STATES}
      )
    WHERE name = $1"
    )
}

/// The database clock, less the lag a completion needs before it is counted.
pub(crate) fn retained_before(schema: &SchemaName) -> String {
    format!("SELECT {schema}.job_now() - interval '{DELTA_LAG_SECONDS} seconds'")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expiry_writes_the_upstream_messages() {
        let schema = SchemaName::default();
        assert!(
            expire_jobs(&schema, "job_common", Expiry::Timeout)
                .contains(r#"{"value": {"message": "job timed out"}}"#)
        );
        let heartbeat = expire_jobs(&schema, "job_common", Expiry::Heartbeat);
        assert!(heartbeat.contains("job heartbeat timeout"));
        assert!(heartbeat.contains("heartbeat_seconds IS NOT NULL"));
    }

    #[test]
    fn dependency_cleanup_walks_one_side() {
        let schema = SchemaName::default();
        let child = cleanup_dependencies(
            &schema,
            "job_common",
            DependencySide::Child,
        );
        assert!(child.contains("child_name = $1"));
        assert!(child.contains("j.id = d.child_id"));
        assert!(!child.contains("parent_"));
        let parent = cleanup_dependencies(
            &schema,
            "job_common",
            DependencySide::Parent,
        );
        assert!(parent.contains("ORDER BY parent_id"));
        assert_eq!(
            cleanup_dependencies_lock("job_common"),
            "job_commoncleanupDependencies"
        );
    }

    #[test]
    fn expiry_locks_per_table() {
        assert_eq!(
            Expiry::Timeout.lock_key("job_common"),
            "job_commonfailJobsByTimeout"
        );
    }
}

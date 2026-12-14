use crate::domain::SchemaName;

/// Missed heartbeats after which a row that never stopped counts as dead.
pub(crate) const INSTANCE_QUIET_BEATS: u32 = 3;
/// Days a row whose heartbeat stopped moving is kept.
pub(crate) const INSTANCE_RETENTION_DAYS: u32 = 7;
/// Dead rows kept across the table, newest start first.
pub(crate) const INSTANCE_DEAD_KEPT: u32 = 1000;
/// Dead rows kept per name and host, so a crash-looping process does not grow the table.
pub(crate) const INSTANCE_DEAD_KEPT_PER_NAME: u32 = 20;

const COLUMNS: &str = "id, name, host, pid, version, node_version, heartbeat_seconds,
      supervise, schedule, migrate, persist_queue_stats, persist_warnings,
      pool_max, pool_total, pool_idle, pool_waiting, workers, metrics, config, application_name, started_on, heartbeat_on";

const VALUES: &str = "$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16,
      $17::text::jsonb, $18::text::jsonb, $19::text::jsonb, current_setting('application_name')";

const BEAT: &str = "pool_max = EXCLUDED.pool_max,
      pool_total = EXCLUDED.pool_total,
      pool_idle = EXCLUDED.pool_idle,
      pool_waiting = EXCLUDED.pool_waiting,
      workers = EXCLUDED.workers,
      metrics = EXCLUDED.metrics,
      heartbeat_on = EXCLUDED.heartbeat_on";

fn dead(schema: &SchemaName) -> String {
    format!(
        "(stopped_on IS NOT NULL OR heartbeat_on < {schema}.job_now() - heartbeat_seconds * {INSTANCE_QUIET_BEATS} * interval '1 second')"
    )
}

/// `$1`..`$19` the instance's columns. Registers it afresh, live from now. Returns its start.
pub(crate) fn register_instance(schema: &SchemaName) -> String {
    format!(
        "INSERT INTO {schema}.instance ({COLUMNS})
    VALUES ({VALUES}, {schema}.job_now(), {schema}.job_now())
    ON CONFLICT (id) DO UPDATE SET
      name = EXCLUDED.name,
      host = EXCLUDED.host,
      pid = EXCLUDED.pid,
      version = EXCLUDED.version,
      node_version = EXCLUDED.node_version,
      heartbeat_seconds = EXCLUDED.heartbeat_seconds,
      supervise = EXCLUDED.supervise,
      schedule = EXCLUDED.schedule,
      migrate = EXCLUDED.migrate,
      persist_queue_stats = EXCLUDED.persist_queue_stats,
      persist_warnings = EXCLUDED.persist_warnings,
      application_name = EXCLUDED.application_name,
      config = EXCLUDED.config,
      started_on = EXCLUDED.started_on,
      stopped_on = NULL,
      crash_restarts = 0,
      crash_restarts_since = NULL,
      {BEAT}
    RETURNING started_on"
    )
}

/// `$1`..`$19` the instance's columns, `$20` its start. Refreshes its row, restoring a pruned one.
pub(crate) fn heartbeat_instance(schema: &SchemaName) -> String {
    format!(
        "INSERT INTO {schema}.instance ({COLUMNS})
    VALUES ({VALUES}, $20::timestamptz, {schema}.job_now())
    ON CONFLICT (id) DO UPDATE SET
      {BEAT}"
    )
}

/// `$1` id. Marks the instance stopped.
pub(crate) fn stop_instance(schema: &SchemaName) -> String {
    format!("UPDATE {schema}.instance SET stopped_on = {schema}.job_now() WHERE id = $1")
}

/// Deletes rows whose heartbeat has not moved for the retention.
pub(crate) fn delete_old_instances(schema: &SchemaName) -> String {
    format!(
        "DELETE FROM {schema}.instance
    WHERE heartbeat_on < {schema}.job_now() - interval '{INSTANCE_RETENTION_DAYS} days'"
    )
}

/// Deletes the dead rows ranked past `keep`, newest start first, among those `filter` selects.
/// Ranked before locking and locked with SKIP LOCKED, so concurrent prunes cannot deadlock.
fn prune_dead_instances(schema: &SchemaName, filter: &str, keep: u32) -> String {
    let dead = dead(schema);
    format!(
        "DELETE FROM {schema}.instance
    WHERE id IN (
      SELECT id FROM {schema}.instance
      WHERE id IN (
        SELECT id FROM (
          SELECT id, row_number() OVER (ORDER BY started_on DESC, id DESC) AS n
          FROM {schema}.instance
          WHERE {filter} AND {dead}
        ) ranked
        WHERE n > {keep}
      )
      FOR UPDATE SKIP LOCKED
    )"
    )
}

/// `$1` id, `$2` name, `$3` host. Bounds the dead rows on this instance's name and host.
pub(crate) fn prune_instance_lives(schema: &SchemaName) -> String {
    prune_dead_instances(
        schema,
        "id <> $1 AND (CASE WHEN $2::text IS NULL THEN name IS NULL AND host = $3 ELSE name = $2 END)",
        INSTANCE_DEAD_KEPT_PER_NAME,
    )
}

/// Bounds the dead rows across the table.
pub(crate) fn trim_dead_instances(schema: &SchemaName) -> String {
    prune_dead_instances(schema, "true", INSTANCE_DEAD_KEPT)
}

/// Earlier lives on this instance's name and host, from rows that ended before it started.
/// `$1` id, `$2` name, `$3` host, `$4` pid, `$5` when its process started: a row with this pid
/// started since then is a sibling in this process, never a predecessor.
fn crash_slot(schema: &SchemaName) -> String {
    format!(
        "me AS (SELECT id, started_on FROM {schema}.instance WHERE id = $1),
    slot AS (
      SELECT i.*
      FROM {schema}.instance i, me
      WHERE i.id <> me.id
        AND i.host = $3
        AND (i.name = $2 OR (i.name IS NULL AND $2::text IS NULL))
        AND i.started_on < me.started_on
        AND i.heartbeat_on <= me.started_on
        AND NOT (i.pid = $4 AND i.started_on >= $5::timestamptz)
    ),
    boundary AS (SELECT max(started_on) AS at FROM slot WHERE stopped_on IS NOT NULL),
    streak AS (
      SELECT s.*
      FROM slot s, boundary b
      WHERE s.stopped_on IS NULL
        AND (b.at IS NULL OR s.started_on > b.at)
    )"
    )
}

/// Whether a row of the streak has crashed: gone quiet, or a life of this pid from before its
/// process started.
fn crash_dead(schema: &SchemaName) -> String {
    format!(
        "(heartbeat_on < {schema}.job_now() - heartbeat_seconds * {INSTANCE_QUIET_BEATS} * interval '1 second'
        OR (pid = $4 AND heartbeat_on < $5::timestamptz))"
    )
}

/// `recount_at`: when the latest row of the streak that still reads live would go quiet, so its
/// crash can be counted then. Null when every row has already gone quiet.
pub(crate) fn crash_recount_at(schema: &SchemaName) -> String {
    let slot = crash_slot(schema);
    let dead = crash_dead(schema);
    format!(
        "WITH {slot}
    SELECT max(heartbeat_on + heartbeat_seconds * {INSTANCE_QUIET_BEATS} * interval '1 second') AS recount_at
    FROM streak
    WHERE NOT {dead}"
    )
}

/// Counts the lives in a row on this name and host that ended without stopping, and writes each
/// one's count and this instance's.
pub(crate) fn count_crash_restarts(schema: &SchemaName) -> String {
    let slot = crash_slot(schema);
    let dead = crash_dead(schema);
    format!(
        "WITH {slot},
    crashed AS (
      SELECT id, crash_restarts, crash_restarts_since, heartbeat_on,
        row_number() OVER (ORDER BY started_on, id) AS n,
        count(*) OVER () AS k
      FROM streak
      WHERE {dead}
    ),
    head AS (
      SELECT crash_restarts AS base, COALESCE(crash_restarts_since, heartbeat_on) AS since, k
      FROM crashed WHERE n = 1
    ),
    counts AS (
      SELECT c.id, h.base + c.n - 1 AS restarts, h.since
      FROM crashed c, head h
      WHERE c.n > 1
      UNION ALL
      SELECT me.id, COALESCE(h.base + h.k, 0), h.since
      FROM me LEFT JOIN head h ON true
    )
    UPDATE {schema}.instance i
    SET crash_restarts = counts.restarts::int,
      crash_restarts_since = counts.since
    FROM counts
    WHERE i.id = counts.id"
    )
}

/// `$1` after or NULL, `$2` limit. Instances by start, then id, with whether each is live.
pub(crate) fn get_instances(schema: &SchemaName) -> String {
    format!(
        "SELECT id, name, host, pid, version, node_version, application_name, heartbeat_seconds,
      supervise, schedule, migrate, persist_queue_stats, persist_warnings,
      pool_max, pool_total, pool_idle, pool_waiting, workers, metrics, config,
      crash_restarts, crash_restarts_since, started_on, heartbeat_on, stopped_on,
      stopped_on IS NULL
        AND heartbeat_on >= {schema}.job_now() - heartbeat_seconds * {INSTANCE_QUIET_BEATS} * interval '1 second' AS live
    FROM {schema}.instance
    WHERE $1::uuid IS NULL
      OR (started_on, id) > ((SELECT started_on FROM {schema}.instance WHERE id = $1::uuid), $1::uuid)
    ORDER BY started_on, id
    LIMIT $2"
    )
}

/// `$1` id. Whether the instance row still exists.
pub(crate) fn instance_exists(schema: &SchemaName) -> String {
    format!("SELECT EXISTS (SELECT 1 FROM {schema}.instance WHERE id = $1::uuid)")
}

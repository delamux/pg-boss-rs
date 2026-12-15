use super::sql::{ACTIVE, FAILED, KEY_STRICT_FIFO, RETRY, STANDARD};
use crate::domain::SchemaName;

/// Dead-lettered jobs a redrive may move: waiting, matching the filters, and not behind a failed or
/// running job of their key in a key_strict_fifo queue. `$1` dead letter queue, `$2` destination
/// override, `$3` source queue, `$4` data containment, `$5` created before, `$6` ids.
fn candidates_predicate(schema: &SchemaName, table: &str) -> String {
    format!(
        "j.name = $1
      AND j.state < {ACTIVE}
      AND NOT EXISTS (
        SELECT 1 FROM {schema}.{table} k
        WHERE j.policy = {KEY_STRICT_FIFO}
          AND k.name = j.name
          AND k.singleton_key = j.singleton_key
          AND k.policy = {KEY_STRICT_FIFO}
          AND k.state IN ({ACTIVE}, {RETRY}, {FAILED})
      )
      AND ($3::text IS NULL OR j.source_name = $3)
      AND ($4::text::jsonb IS NULL OR j.data @> $4::text::jsonb)
      AND ($5::timestamptz IS NULL OR j.created_on < $5)
      AND ($6::uuid[] IS NULL OR j.id = ANY($6::uuid[]))"
    )
}

/// `$7` limit. Moves up to `$7` dead-lettered jobs, oldest first, back to their source queue (or
/// `$2`) as new jobs with the destination's settings, repoints flow dependencies to them, and fails
/// in place those the destination's policy refuses. Returns how many moved.
pub(crate) fn redrive_jobs(schema: &SchemaName, table: &str) -> String {
    let predicate = candidates_predicate(schema, table);
    format!(
        "WITH candidates AS (
      SELECT j.id, gen_random_uuid() AS new_id
      FROM {schema}.{table} j
      JOIN {schema}.queue q ON q.name = COALESCE($2, j.source_name)
      WHERE {predicate}
      ORDER BY j.created_on
      LIMIT $7
      FOR UPDATE OF j SKIP LOCKED
    ),
    ins AS (
      INSERT INTO {schema}.job (id, name, data, priority, retry_limit, retry_backoff, retry_delay, retry_delay_max,
        expire_seconds, start_after, created_on, keep_until, deletion_seconds, policy, singleton_key, group_id,
        group_tier, heartbeat_seconds, dead_letter, source_root_id, trace_context, blocking)
      SELECT c.new_id, COALESCE($2, m.source_name), m.data, m.priority, q.retry_limit, q.retry_backoff,
        q.retry_delay, q.retry_delay_max, q.expire_seconds, {schema}.job_now(), {schema}.job_now(),
        {schema}.job_now() + q.retention_seconds * interval '1s', q.deletion_seconds, q.policy,
        m.singleton_key, m.group_id, m.group_tier, q.heartbeat_seconds, q.dead_letter,
        COALESCE(m.source_root_id, m.source_id), m.trace_context,
        EXISTS (SELECT 1 FROM {schema}.job_dependency d WHERE d.parent_name = m.source_name AND d.parent_id = m.source_id)
      FROM candidates c
        JOIN {schema}.{table} m ON m.name = $1 AND m.id = c.id
        JOIN {schema}.queue q ON q.name = COALESCE($2, m.source_name)
      ORDER BY m.created_on
      ON CONFLICT DO NOTHING
      RETURNING id
    ),
    settled AS (
      SELECT c.id, i.id IS NOT NULL AS inserted
      FROM candidates c LEFT JOIN ins i ON i.id = c.new_id
    ),
    removed AS (
      DELETE FROM {schema}.{table}
      WHERE name = $1 AND id IN (SELECT id FROM settled WHERE inserted)
    ),
    repointed AS (
      UPDATE {schema}.job_dependency d
      SET parent_name = r.new_name, parent_id = r.new_id
      FROM (
        SELECT c.new_id, COALESCE($2, m.source_name) AS new_name, m.source_name, m.source_id
        FROM candidates c
          JOIN ins i ON i.id = c.new_id
          JOIN {schema}.{table} m ON m.name = $1 AND m.id = c.id
      ) r
      WHERE d.parent_name = r.source_name AND d.parent_id = r.source_id
    ),
    conflicted AS (
      UPDATE {schema}.{table} j
      SET state = {FAILED},
        completed_on = {schema}.job_now(),
        source_output = COALESCE(j.source_output, j.output),
        output = jsonb_build_object(
          'message', 'Not redriven: queue ' || q.name || CASE
            WHEN j.singleton_key IS NULL THEN ' already has a job this one conflicts with'
            ELSE ' already has a job with singletonKey ' || j.singleton_key
          END || ' under its ' || COALESCE(q.policy, {STANDARD}) || ' policy',
          'reason', 'redrive_conflict',
          'destination', q.name,
          'policy', q.policy,
          'singletonKey', j.singleton_key
        )
      FROM settled s, {schema}.queue q
      WHERE j.name = $1
        AND j.id = s.id
        AND NOT s.inserted
        AND q.name = COALESCE($2, j.source_name)
        AND (j.policy IS DISTINCT FROM {KEY_STRICT_FIFO} OR j.singleton_key IS NULL OR j.id IN (
          SELECT DISTINCT ON (m.singleton_key) m.id
          FROM {schema}.{table} m
          WHERE m.name = $1
            AND m.id IN (SELECT id FROM settled WHERE NOT inserted)
            AND m.policy = {KEY_STRICT_FIFO}
          ORDER BY m.singleton_key, m.created_on, m.id
        ))
    )
    SELECT count(*)::int AS moved FROM ins"
    )
}

/// `$7` limit per kind. The destination each matching job would go to; NULL when it has nowhere to
/// go. Reads up to `$7` routable and `$7` unroutable jobs.
pub(crate) fn preview_redrive(schema: &SchemaName, table: &str) -> String {
    let predicate = candidates_predicate(schema, table);
    let side = |routable: bool| {
        let (destination, check) = match routable {
            true => ("q.name", "q.name IS NOT NULL"),
            false => ("NULL::text", "q.name IS NULL"),
        };
        format!(
            "(SELECT {destination} AS destination
      FROM {schema}.{table} j
      LEFT JOIN {schema}.queue q ON q.name = COALESCE($2, j.source_name)
      WHERE {predicate}
        AND {check}
      LIMIT $7)"
        )
    };
    format!(
        "{}\n    UNION ALL\n    {}",
        side(true),
        side(false)
    )
}

/// `$1` queue, `$2` key to page after, `$3` limit. Keys whose failed job holds back a
/// key_strict_fifo queue.
pub(crate) fn get_blocked_keys(schema: &SchemaName, table: &str) -> String {
    format!(
        "SELECT DISTINCT singleton_key
    FROM {schema}.{table}
    WHERE name = $1
      AND state = {FAILED}
      AND policy = {KEY_STRICT_FIFO}
      AND ($2::text IS NULL OR singleton_key > $2)
    ORDER BY singleton_key
    LIMIT $3"
    )
}

use super::sql::COMPLETED;
use crate::domain::SchemaName;

/// Parents unblocked per resolve statement; a pass repeats while a batch comes back full.
pub(crate) const FLOW_BATCH_SIZE: i32 = 1000;
/// Most batches one pass resolves per chunk of queues.
pub(crate) const MAX_BATCHES_PER_PASS: u32 = 100;

/// `$1` JSON array of `{child_name, child_id, parent_name, parent_id}`.
pub(crate) fn insert_dependencies(schema: &SchemaName) -> String {
    format!(
        "INSERT INTO {schema}.job_dependency (child_name, child_id, parent_name, parent_id)
    SELECT child_name, child_id, parent_name, parent_id
    FROM json_to_recordset($1::text::json) AS x (child_name text, child_id uuid, parent_name text, parent_id uuid)
    ON CONFLICT DO NOTHING"
    )
}

/// `$1` child queue, `$2` child id, `$3` and `$4` the parent to page after, `$5` limit.
pub(crate) fn get_dependencies(schema: &SchemaName) -> String {
    format!(
        "SELECT parent_name, parent_id
    FROM {schema}.job_dependency
    WHERE child_name = $1 AND child_id = $2
      AND ($3::text IS NULL OR (parent_name, parent_id) > ($3::text, $4::uuid))
    ORDER BY parent_name, parent_id
    LIMIT $5"
    )
}

/// Like [`get_dependencies`], with the output of each parent that still exists.
pub(crate) fn get_dependency_outputs(schema: &SchemaName) -> String {
    format!(
        "SELECT d.parent_name, d.parent_id, j.output
    FROM {schema}.job_dependency d
    JOIN {schema}.job j ON j.name = d.parent_name AND j.id = d.parent_id
    WHERE d.child_name = $1 AND d.child_id = $2
      AND ($3::text IS NULL OR (d.parent_name, d.parent_id) > ($3::text, $4::uuid))
    ORDER BY d.parent_name, d.parent_id
    LIMIT $5"
    )
}

/// `$1` parent queue, `$2` parent id, `$3` and `$4` the child to page after, `$5` limit.
pub(crate) fn get_dependents(schema: &SchemaName) -> String {
    format!(
        "SELECT child_name, child_id
    FROM {schema}.job_dependency
    WHERE parent_name = $1 AND parent_id = $2
      AND ($3::text IS NULL OR (child_name, child_id) > ($3::text, $4::uuid))
    ORDER BY child_name, child_id
    LIMIT $5"
    )
}

/// `$1` interval seconds. Claims the flow pass when the last one is at least that old.
pub(crate) fn claim_flow(schema: &SchemaName) -> String {
    format!(
        "UPDATE {schema}.version
    SET flow_on = {schema}.job_now()
    WHERE EXTRACT(EPOCH FROM ({schema}.job_now() - COALESCE(flow_on, {schema}.job_now() - interval '1 week'))) >= $1::float8
    RETURNING 1"
    )
}

/// `$1` queue names. Counts the completed parents of up to [`FLOW_BATCH_SIZE`] blocking jobs
/// against their children, starts the children with nothing left to wait for, and clears the
/// parents' blocking flag. Returns how many parents it resolved.
pub(crate) fn resolve_flow_jobs(schema: &SchemaName, table: &str) -> String {
    format!(
        "WITH locked_parents AS (
      SELECT j.name, j.id
      FROM {schema}.{table} j
      WHERE j.blocking
        AND j.state = {COMPLETED}
        AND j.name = ANY($1::text[])
      ORDER BY j.name, j.id
      FOR UPDATE OF j SKIP LOCKED
      LIMIT {FLOW_BATCH_SIZE}
    ),
    decremented AS (
      SELECT d.child_name, d.child_id, count(*)::int AS n
      FROM {schema}.job_dependency d
      JOIN locked_parents p ON d.parent_name = p.name AND d.parent_id = p.id
      GROUP BY d.child_name, d.child_id
    ),
    locked_children AS (
      SELECT j.name, j.id, d.n
      FROM {schema}.job j
      JOIN decremented d ON d.child_name = j.name AND d.child_id = j.id
      WHERE j.blocked
      ORDER BY j.name, j.id
      FOR UPDATE OF j
    ),
    unblocked AS (
      UPDATE {schema}.job j
      SET pending_dependencies = GREATEST(j.pending_dependencies - lc.n, 0),
        blocked = GREATEST(j.pending_dependencies - lc.n, 0) > 0,
        start_after = CASE WHEN GREATEST(j.pending_dependencies - lc.n, 0) = 0
          THEN GREATEST(j.start_after, {schema}.job_now())
          ELSE j.start_after END
      FROM locked_children lc
      WHERE j.name = lc.name AND j.id = lc.id
      RETURNING 1
    ),
    cleared AS (
      UPDATE {schema}.{table} j
      SET blocking = false
      FROM locked_parents p
      WHERE j.name = p.name AND j.id = p.id
      RETURNING 1
    )
    SELECT count(*)::int AS resolved FROM cleared"
    )
}

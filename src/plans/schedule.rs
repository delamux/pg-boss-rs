use crate::domain::SchemaName;

const COLUMNS: &str =
    "name, key, cron, timezone, data, options, created_on, updated_on, sent_on, last_job_id, kind";

/// `$1` queue, `$2` key, `$3` expression, `$4` timezone, `$5` data, `$6` options, `$7` kind. A
/// schedule whose timing did not change keeps its send cursor.
pub(crate) fn upsert(schema: &SchemaName) -> String {
    format!(
        "INSERT INTO {schema}.schedule (name, key, kind, cron, timezone, data, options, created_on, updated_on, sent_on)
    VALUES ($1, $2, $7, $3, $4, $5, $6, {schema}.job_now(), {schema}.job_now(), {schema}.job_now())
    ON CONFLICT (name, key) DO UPDATE SET
      kind = EXCLUDED.kind,
      cron = EXCLUDED.cron,
      timezone = EXCLUDED.timezone,
      data = EXCLUDED.data,
      options = EXCLUDED.options,
      updated_on = {schema}.job_now(),
      sent_on = CASE
        WHEN schedule.cron = EXCLUDED.cron
          AND COALESCE(schedule.timezone, 'UTC') = COALESCE(EXCLUDED.timezone, 'UTC')
          AND COALESCE(schedule.options->>'precision', 'minute') = COALESCE(EXCLUDED.options->>'precision', 'minute')
        THEN schedule.sent_on
        ELSE {schema}.job_now()
      END"
    )
}

/// `$1` queue, `$2` key.
pub(crate) fn delete(schema: &SchemaName) -> String {
    format!("DELETE FROM {schema}.schedule WHERE name = $1 AND key = $2")
}

/// `$1` queue filter, `$2` key filter, `$3` and `$4` the (queue, key) to page after, `$5` limit.
pub(crate) fn list(schema: &SchemaName) -> String {
    format!(
        "SELECT {COLUMNS} FROM {schema}.schedule
    WHERE ($1::text IS NULL OR name = $1)
      AND ($2::text IS NULL OR key = $2)
      AND ($3::text IS NULL OR (name, key) > ($3::text, $4::text))
    ORDER BY name, key
    LIMIT $5"
    )
}

/// The database's job clock.
pub(crate) fn database_now(schema: &SchemaName) -> String {
    format!("SELECT {schema}.job_now()")
}

/// Cron schedules with second precision.
pub(crate) fn list_second_precision(schema: &SchemaName) -> String {
    format!(
        "SELECT {COLUMNS} FROM {schema}.schedule
    WHERE options->>'precision' = 'second'
    ORDER BY name, key"
    )
}

/// `$1` interval seconds. Claims the cron pass when the last one is at least that old. Returns
/// whether it was claimed and the database time.
pub(crate) fn claim_cron(schema: &SchemaName) -> String {
    format!(
        "WITH claim AS (
      UPDATE {schema}.version
      SET cron_on = {schema}.job_now()
      WHERE EXTRACT(EPOCH FROM ({schema}.job_now() - COALESCE(cron_on, {schema}.job_now() - interval '1 week'))) >= $1::float8
      RETURNING 1
    )
    SELECT EXISTS (SELECT 1 FROM claim), {schema}.job_now()"
    )
}

/// `$1` queue, `$2` key, `$3` previous cursor, `$4` new cursor. Moves the send cursor only if no
/// other pass moved it first.
pub(crate) fn advance_cursor(schema: &SchemaName) -> String {
    format!(
        "UPDATE {schema}.schedule SET sent_on = $4
    WHERE name = $1 AND key = $2 AND sent_on IS NOT DISTINCT FROM $3
    RETURNING 1"
    )
}

/// `$1` queue, `$2` key, `$3` job id.
pub(crate) fn set_last_job(schema: &SchemaName) -> String {
    format!("UPDATE {schema}.schedule SET last_job_id = $3 WHERE name = $1 AND key = $2")
}

use super::{
    jobs::{JOB_INSERT_COLUMNS, job_insert_values, job_recordset_columns, job_start_after},
    notify::channel,
    sql::{CANCELLED, COMPLETED, literal},
};
use crate::domain::{QueueName, SEND_IT_QUEUE, SchemaName};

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
/// whether it was claimed, the database time, and the age in seconds of the claim it replaced or
/// found (`NULL` when no pass ever ran), which tells a refused client when the winner's interval
/// runs out.
pub(crate) fn claim_cron(schema: &SchemaName) -> String {
    format!(
        "WITH prior AS (
      SELECT cron_on FROM {schema}.version
    ),
    claim AS (
      UPDATE {schema}.version
      SET cron_on = {schema}.job_now()
      WHERE EXTRACT(EPOCH FROM ({schema}.job_now() - COALESCE(cron_on, {schema}.job_now() - interval '1 week'))) >= $1::float8
      RETURNING 1
    )
    SELECT EXISTS (SELECT 1 FROM claim),
      {schema}.job_now(),
      EXTRACT(EPOCH FROM ({schema}.job_now() - (SELECT max(cron_on) FROM prior)))::float8"
    )
}

/// The cron statement for one schedule. `$1` queue, `$2` key, `$3` the cursor the pass read, `$4`
/// the cursor it moves to, `$5` the JSON jobs, each read like a sent job plus `occurrence`, and,
/// for minute precision, `slot` and `bridgeKey`.
///
/// Moving the cursor claims the occurrences after `$3` up to `$4`; a pass that lost the race to
/// another client inserts nothing. A job whose occurrence a release before 12.40 already filed on
/// [`SEND_IT_QUEUE`] is not eligible; every other eligible minute job files a completed bridge row
/// there under the same singleton key and slot, so those releases skip it in turn. Returns whether
/// the cursor moved, the eligible jobs the queue refused, and the ids it inserted.
pub(crate) fn send_scheduled_jobs(
    schema: &SchemaName,
    table: &str,
    name: &QueueName,
    notify: bool,
) -> String {
    let queue = literal(name.as_str());
    let send_it = literal(SEND_IT_QUEUE);
    let columns = job_recordset_columns("occurrence timestamptz, slot text, \"bridgeKey\" text, ");
    let start_after = job_start_after(schema, "r");
    let values = job_insert_values(schema, &queue, "");
    let notified = match notify {
        false => String::new(),
        true => format!(
            ",
    notified AS (
      SELECT pg_notify({channel}, CASE
          WHEN bool_or(start_after <= {schema}.job_now()) THEN {queue}
          ELSE {queue} || '|' || CEIL(EXTRACT(EPOCH FROM (MIN(start_after) - {schema}.job_now())) * 1000)::bigint
        END)
      FROM ins
      HAVING bool_or(start_after <= {schema}.job_now() + interval '30 seconds')
    )",
            channel = channel(schema)
        ),
    };
    let notified_guard = match notify {
        false => "",
        true => "WHERE (SELECT count(*) FROM notified) >= 0",
    };
    format!(
        "WITH claimed AS (
      UPDATE {schema}.schedule SET sent_on = $4::timestamptz
      WHERE name = $1 AND key = $2
        AND sent_on IS NOT DISTINCT FROM $3::timestamptz
        AND ($3::timestamptz IS NULL OR $3::timestamptz < $4::timestamptz)
      RETURNING 1
    ),
    x AS (
      SELECT r.*,
        {start_after}
      FROM json_to_recordset($5::text::json) AS r (
        {columns}
      )
      WHERE EXISTS (SELECT 1 FROM claimed)
        AND ($3::timestamptz IS NULL OR r.occurrence > $3::timestamptz)
        AND NOT EXISTS (
          SELECT 1 FROM {schema}.job b
          WHERE b.name = {send_it}
            AND b.state <> {CANCELLED}
            AND b.singleton_key = r.\"bridgeKey\"
            AND b.singleton_on = r.slot::timestamp
        )
    ),
    ins AS (
      INSERT INTO {schema}.{table} (
        {JOB_INSERT_COLUMNS}
      )
      SELECT
        {values}
      FROM x
      LEFT JOIN {schema}.queue q ON q.name = {queue}
      ORDER BY x.occurrence
      ON CONFLICT DO NOTHING
      RETURNING id, start_after
    ),
    bridged AS (
      INSERT INTO {schema}.job (name, data, state, completed_on, start_after, created_on, singleton_key, singleton_on, policy)
      SELECT {send_it},
        json_build_object('name', $1::text, 'key', $2::text, 'slot', x.slot)::jsonb,
        {COMPLETED},
        {schema}.job_now(),
        {schema}.job_now(),
        {schema}.job_now(),
        x.\"bridgeKey\",
        x.slot::timestamp,
        (SELECT policy FROM {schema}.queue WHERE name = {send_it})
      FROM x
      WHERE x.\"bridgeKey\" IS NOT NULL
      ON CONFLICT DO NOTHING
      RETURNING 1
    ){notified}
    SELECT EXISTS (SELECT 1 FROM claimed),
      COALESCE(array_agg(x.id) FILTER (WHERE NOT EXISTS (SELECT 1 FROM ins WHERE ins.id = x.id)), '{{}}'),
      ARRAY(SELECT id FROM ins)
    FROM x
    {notified_guard}"
    )
}

/// `$1` queue, `$2` key, `$3` job id.
/// `$1` queue, `$2` key, `$3` job id.
pub(crate) fn set_last_job(schema: &SchemaName) -> String {
    format!("UPDATE {schema}.schedule SET last_job_id = $3 WHERE name = $1 AND key = $2")
}

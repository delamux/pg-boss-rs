use serde_json::{Value, json};

use super::{
    notify::channel,
    payload,
    sql::{
        ACTIVE, CANCELLED, COMPLETED, CREATED, FAILED, KEY_STRICT_FIFO, RETAINED_STATES, RETRY,
        literal,
    },
};
use crate::domain::{
    JobGroup, PROGRESS_KEY, QueueName, SchemaName, SendOptions, Throttle,
    defaults::{
        DELETION_SECONDS, EXPIRE_SECONDS, RETENTION_SECONDS, RETRY_DELAY_SECONDS, RETRY_LIMIT,
    },
};

/// Columns a worker gets for each fetched job.
pub(crate) const JOB_COLUMNS: &str = "j.id, j.name, j.data, j.retry_count, j.expire_seconds, j.heartbeat_seconds, j.group_id, j.group_tier";

/// Columns added for callers that ask for every stored field.
pub(crate) const DETAIL_COLUMNS: &str = "j.policy::text AS policy, j.state::text AS state, j.priority, j.retry_limit, j.retry_delay,
      j.retry_backoff, j.retry_delay_max, j.start_after, j.started_on, j.singleton_key, j.singleton_on,
      j.deletion_seconds, j.heartbeat_on, j.created_on, j.completed_on, j.keep_until, j.dead_letter, j.output,
      j.source_name, j.source_id, j.source_retry_count, j.source_output,
      j.blocked, j.blocking, j.pending_dependencies";

/// Columns copied as they are when a failed job is written back.
const CARRIED_COLUMNS: [&str; 30] = [
    "id",
    "name",
    "priority",
    "data",
    "retry_limit",
    "retry_count",
    "retry_delay",
    "retry_backoff",
    "retry_delay_max",
    "started_on",
    "singleton_key",
    "singleton_on",
    "group_id",
    "group_tier",
    "expire_seconds",
    "deletion_seconds",
    "created_on",
    "policy",
    "dead_letter",
    "heartbeat_seconds",
    "blocked",
    "blocking",
    "pending_dependencies",
    "source_name",
    "source_id",
    "source_created_on",
    "source_retry_count",
    "source_output",
    "source_root_id",
    "trace_context",
];

pub(crate) fn job_payload(
    data: Option<&Value>,
    options: &SendOptions,
    offset: Option<u64>,
) -> Value {
    let settings = &options.settings;
    let group = options.group.as_ref();
    let own = [
        ("id", options.id.map(|id| json!(id))),
        ("data", data.cloned()),
        (
            "priority",
            options.priority.map(|priority| json!(priority)),
        ),
        (
            "startAfter",
            payload::start_after(options.start_after),
        ),
        (
            "singletonKey",
            options.singleton_key.as_ref().map(|key| json!(key)),
        ),
        (
            "singletonSeconds",
            options
                .throttle
                .map(|Throttle { seconds, .. }| json!(seconds)),
        ),
        (
            "singletonOffset",
            offset.map(|offset| json!(offset)),
        ),
        (
            "groupId",
            group.map(|JobGroup { id, .. }| json!(id)),
        ),
        (
            "groupTier",
            group
                .and_then(|JobGroup { tier, .. }| tier.as_ref())
                .map(|tier| json!(tier)),
        ),
        (
            "heartbeatSeconds",
            payload::seconds(settings.heartbeat),
        ),
        (
            "deadLetter",
            settings
                .dead_letter
                .as_ref()
                .map(|name| json!(name.as_str())),
        ),
    ];
    payload::object(own.into_iter().chain(payload::settings_fields(settings))).into()
}

/// Inserts the jobs in `$1`, a JSON array of job payloads, and returns the ids of those that were
/// not deduplicated away.
pub(crate) fn insert_jobs(
    schema: &SchemaName,
    table: &str,
    name: &QueueName,
    notify: bool,
) -> String {
    insert_jobs_marked(schema, table, name, notify, false)
}

/// The columns a JSON job payload is read with, `extra` declared before the group columns.
pub(crate) fn job_recordset_columns(extra: &str) -> String {
    format!(
        "id uuid, data jsonb, priority integer, \"startAfter\" text, \"singletonKey\" text,
        \"singletonSeconds\" integer, \"singletonOffset\" integer, {extra}\"groupId\" text, \"groupTier\" text,
        \"expireInSeconds\" integer, \"deleteAfterSeconds\" integer, \"retentionSeconds\" integer,
        \"retryLimit\" integer, \"retryDelay\" integer, \"retryBackoff\" boolean, \"retryDelayMax\" integer,
        \"heartbeatSeconds\" integer, \"deadLetter\" text, blocked boolean, blocking boolean,
        \"pendingDependencies\" integer, \"traceContext\" jsonb"
    )
}

/// When a payload row `alias` starts: an absolute instant, or an interval from the job clock.
pub(crate) fn job_start_after(schema: &SchemaName, alias: &str) -> String {
    format!(
        "CASE
          WHEN right({alias}.\"startAfter\", 1) = 'Z' OR {alias}.\"startAfter\" ~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}'
            THEN {alias}.\"startAfter\"::timestamptz
          ELSE {schema}.job_now() + COALESCE({alias}.\"startAfter\", '0')::interval
        END AS start_after"
    )
}

/// The columns [`job_insert_values`] fills, in its order.
pub(crate) const JOB_INSERT_COLUMNS: &str = "id, name, data, priority, start_after, created_on, singleton_key, singleton_on, group_id, group_tier,
      expire_seconds, deletion_seconds, keep_until, retry_limit, retry_delay, retry_backoff, retry_delay_max,
      policy, dead_letter, heartbeat_seconds, blocked, blocking, pending_dependencies, trace_context";

/// The values of a job inserted from payload row `x` joined with its queue `q`. `slot` is a `WHEN`
/// clause that names the throttle slot before the one computed from `singletonSeconds`.
pub(crate) fn job_insert_values(schema: &SchemaName, name: &str, slot: &str) -> String {
    format!(
        "COALESCE(x.id, gen_random_uuid()),
      {name},
      x.data,
      COALESCE(x.priority, 0),
      x.start_after,
      {schema}.job_now(),
      x.\"singletonKey\",
      CASE {slot}
        WHEN x.\"singletonSeconds\" IS NOT NULL
        THEN 'epoch'::timestamp + '1s'::interval * (x.\"singletonSeconds\"::float8 * floor(
          (date_part('epoch', {schema}.job_now()) + COALESCE(x.\"singletonOffset\", 0)::float8) / x.\"singletonSeconds\"::float8))
      END,
      x.\"groupId\",
      x.\"groupTier\",
      COALESCE(x.\"expireInSeconds\", q.expire_seconds, {EXPIRE_SECONDS}),
      COALESCE(x.\"deleteAfterSeconds\", q.deletion_seconds, {DELETION_SECONDS}),
      x.start_after + COALESCE(x.\"retentionSeconds\", q.retention_seconds, {RETENTION_SECONDS}) * interval '1s',
      COALESCE(x.\"retryLimit\", q.retry_limit, {RETRY_LIMIT}),
      COALESCE(x.\"retryDelay\", q.retry_delay, {RETRY_DELAY_SECONDS}),
      COALESCE(x.\"retryBackoff\", q.retry_backoff, false),
      COALESCE(x.\"retryDelayMax\", q.retry_delay_max),
      q.policy,
      COALESCE(x.\"deadLetter\", q.dead_letter),
      COALESCE(x.\"heartbeatSeconds\", q.heartbeat_seconds),
      COALESCE(x.blocked, false),
      COALESCE(x.blocking, false),
      COALESCE(x.\"pendingDependencies\", 0),
      x.\"traceContext\""
    )
}

/// Like [`insert_jobs`]; `upsert_by_key` marks the rows as upserted by singleton key, which is what
/// the queue's upsert index keys on.
pub(crate) fn insert_jobs_marked(
    schema: &SchemaName,
    table: &str,
    name: &QueueName,
    notify: bool,
    upsert_by_key: bool,
) -> String {
    let queue = literal(name.as_str());
    let (marker_column, marker_value) = if upsert_by_key {
        (", upsert_by_key", ", true")
    } else {
        ("", "")
    };
    let values = job_insert_values(schema, &queue, "");
    let start_after = job_start_after(schema, "r");
    let columns = job_recordset_columns("");
    let insert = format!(
        "INSERT INTO {schema}.{table} (
      {JOB_INSERT_COLUMNS}{marker_column}
    )
    SELECT
      {values}{marker_value}
    FROM (
      SELECT r.*,
        {start_after}
      FROM json_to_recordset($1::text::json) AS r (
        {columns}
      )
    ) x
    LEFT JOIN {schema}.queue q ON q.name = {queue}
    ORDER BY x.\"singletonKey\"
    ON CONFLICT DO NOTHING
    RETURNING id, start_after"
    );
    if notify {
        format!(
            "WITH ins AS ({insert}),
    notified AS (
      SELECT pg_notify({channel}, {payload})
      FROM ins
      HAVING {due}
    )
    SELECT id FROM ins WHERE (SELECT count(*) FROM notified) >= 0",
            channel = channel(schema),
            payload = super::notify::notify_payload(schema, &queue, "start_after"),
            due = super::notify::notify_due(schema, "start_after"),
        )
    } else {
        format!("WITH ins AS ({insert}) SELECT id FROM ins")
    }
}

/// The tail of every settle statement: how many rows `results` holds, and their ids.
const SETTLED_COUNT_AND_IDS: &str =
    "SELECT count(*), COALESCE(array_agg(id), '{}'::uuid[]) AS ids FROM results";

/// Limits a statement to the attempts in parameter `param`: `id:retry_count` keys of active jobs.
pub(crate) fn attempt_fence(param: u8) -> String {
    format!(
        "AND state = {ACTIVE} AND (id::text || ':' || retry_count::text) = ANY(${param}::text[])"
    )
}

fn fence_if(fenced: bool, param: u8) -> String {
    if !fenced {
        return String::new();
    }
    attempt_fence(param)
}

/// `$1` queue, `$2` ids, `$3` output, `$4` attempts when `fenced`. With `include_queued`, jobs not
/// yet started complete too, and lose any pending dependency. Returns `count` and `ids`.
pub(crate) fn complete_jobs(
    schema: &SchemaName,
    table: &str,
    include_queued: bool,
    fenced: bool,
) -> String {
    let (blocked, pending, states) = if include_queued {
        (
            "false",
            "0",
            format!("state < {COMPLETED}"),
        )
    } else {
        (
            "blocked",
            "pending_dependencies",
            format!("state = {ACTIVE}"),
        )
    };
    let fence = fence_if(fenced, 4);
    format!(
        "WITH results AS (
      UPDATE {schema}.{table}
      SET completed_on = {schema}.job_now(),
        state = {COMPLETED},
        output = $3::jsonb,
        blocked = {blocked},
        pending_dependencies = {pending}
      WHERE name = $1
        AND id = ANY($2::uuid[])
        AND {states}
        {fence}
      RETURNING id
    )
    {SETTLED_COUNT_AND_IDS}"
    )
}

/// `$1` queue, `$2` ids, `$3` attempts when `fenced`. Returns `count` and `ids`.
pub(crate) fn cancel_jobs(schema: &SchemaName, table: &str, fenced: bool) -> String {
    let fence = fence_if(fenced, 3);
    format!(
        "WITH results AS (
      UPDATE {schema}.{table}
      SET completed_on = {schema}.job_now(),
        state = {CANCELLED}
      WHERE name = $1
        AND id = ANY($2::uuid[])
        AND state < {COMPLETED}
        {fence}
      RETURNING id
    )
    {SETTLED_COUNT_AND_IDS}"
    )
}

/// `$1` queue, `$2` ids, `$3` attempts. Puts active jobs back to created as `restore_jobs` does,
/// but only under the attempts given. Returns `count` and `ids`.
pub(crate) fn release_jobs(schema: &SchemaName, table: &str) -> String {
    let fence = attempt_fence(3);
    format!(
        "WITH results AS (
      UPDATE {schema}.{table}
      SET state = {CREATED},
        started_on = NULL,
        heartbeat_on = NULL,
        upsert_by_key = NULL
      WHERE name = $1
        AND id = ANY($2::uuid[])
        {fence}
      RETURNING id
    )
    {SETTLED_COUNT_AND_IDS}"
    )
}

/// `$1` queue, `$2` ids. Returns `count` and `retained`.
pub(crate) fn resume_jobs(schema: &SchemaName, table: &str) -> String {
    format!(
        "WITH results AS (
      UPDATE {schema}.{table} j
      SET completed_on = NULL,
        state = {CREATED},
        upsert_by_key = NULL,
        start_after = GREATEST(j.start_after, {schema}.job_now()),
        keep_until = GREATEST(j.start_after, {schema}.job_now()) + (j.keep_until - j.start_after)
      FROM (
        SELECT id, completed_on FROM {schema}.{table}
        WHERE name = $1 AND id = ANY($2::uuid[]) AND state = {CANCELLED}
      ) r
      WHERE j.name = $1 AND j.id = r.id AND j.state = {CANCELLED}
      RETURNING r.completed_on
    )
    SELECT count(*),
      count(*) FILTER (WHERE completed_on <= (SELECT retained_on FROM {schema}.queue WHERE name = $1)) AS retained
    FROM results"
    )
}

/// `$1` queue, `$2` ids. Returns `count`.
pub(crate) fn retry_jobs(schema: &SchemaName, table: &str) -> String {
    format!(
        "WITH results AS (
      UPDATE {schema}.{table}
      SET state = {RETRY},
        retry_limit = retry_limit + 1,
        completed_on = NULL,
        start_after = GREATEST(start_after, {schema}.job_now()),
        keep_until = GREATEST(start_after, {schema}.job_now()) + (keep_until - start_after)
      WHERE name = $1
        AND id = ANY($2::uuid[])
        AND state = {FAILED}
      RETURNING 1
    )
    SELECT count(*) FROM results"
    )
}

/// `$1` queue, `$2` ids, `$3` attempts when `fenced`. Returns `count`, `ids` and `retained`.
pub(crate) fn delete_jobs(schema: &SchemaName, table: &str, fenced: bool) -> String {
    let fence = fence_if(fenced, 3);
    format!(
        "WITH results AS (
      DELETE FROM {schema}.{table}
      WHERE name = $1
        AND id = ANY($2::uuid[])
        {fence}
      RETURNING id, state, completed_on
    )
    SELECT count(*), COALESCE(array_agg(id), '{{}}'::uuid[]) AS ids,
      count(*) FILTER (WHERE {RETAINED_STATES}
        AND completed_on <= (SELECT retained_on FROM {schema}.queue WHERE name = $1)) AS retained
    FROM results"
    )
}

/// `$1` queue, `$2` ids, `$3` output, `$4` attempts when `fenced`. Moves each job to retry or
/// failed, and copies the failed ones that have a dead letter queue into it. Returns `count` and
/// `ids`.
pub(crate) fn fail_jobs(schema: &SchemaName, table: &str, fenced: bool) -> String {
    let predicate = format!(
        "name = $1 AND id = ANY($2::uuid[]) AND state < {COMPLETED} {}",
        fence_if(fenced, 4)
    );
    let body = fail_body(
        schema,
        table,
        &predicate,
        "$3::jsonb",
        FailMode::Retry,
    );
    format!("WITH {body} {SETTLED_COUNT_AND_IDS}")
}

/// `$1` queue, `$2` ids, `$3` output, `$4` attempts, `$5` delay in seconds or NULL. Puts jobs
/// still active under the attempt given back to wait for a service, without spending a retry.
/// Returns `count` and `ids`.
pub(crate) fn postpone_jobs(schema: &SchemaName, table: &str) -> String {
    let predicate = format!(
        "name = $1 AND id = ANY($2::uuid[]) {}",
        attempt_fence(4)
    );
    let body = fail_body(
        schema,
        table,
        &predicate,
        "$3::jsonb",
        FailMode::Postpone,
    );
    format!("WITH {body} {SETTLED_COUNT_AND_IDS}")
}

/// The per-job input of the `*_with_outputs` statements: the attempt each job was fetched at.
const OUTPUTS_INPUT: &str = "outputs AS (
      SELECT * FROM jsonb_to_recordset($2::text::jsonb) AS x (id uuid, retry_count int, output jsonb)
    )";

/// `$1` queue, `$2` JSON array of `{id, retry_count, output}`. Completes jobs still active under
/// the attempt given, each with its own output. Returns `count` and `ids`.
pub(crate) fn complete_jobs_with_outputs(schema: &SchemaName, table: &str) -> String {
    format!(
        "WITH {OUTPUTS_INPUT},
    results AS (
      UPDATE {schema}.{table} j
      SET completed_on = {schema}.job_now(),
        state = {COMPLETED},
        output = o.output
      FROM outputs o
      WHERE j.name = $1
        AND j.id = o.id
        AND j.state = {ACTIVE}
        AND j.retry_count = o.retry_count
      RETURNING j.id
    )
    {SETTLED_COUNT_AND_IDS}"
    )
}

/// `$1` queue, `$2` JSON array of `{id, retry_count, output}`. Fails jobs still active under the
/// attempt given, each with its own output. Returns `count` and `ids`.
pub(crate) fn fail_jobs_with_outputs(schema: &SchemaName, table: &str, mode: FailMode) -> String {
    let body = fail_body(
        schema,
        table,
        &format!(
            "name = $1 AND (id, retry_count) IN (SELECT id, retry_count FROM outputs) AND state = {ACTIVE}"
        ),
        "(SELECT o.output FROM outputs o WHERE o.id = deleted_jobs.id)",
        mode,
    );
    format!("WITH {OUTPUTS_INPUT},\n    {body}\n    {SETTLED_COUNT_AND_IDS}")
}

/// Whether a failure may use the job's remaining retries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailMode {
    /// Retry while retries remain, then fail and dead-letter.
    Retry,
    /// Fail at once and dead-letter, whatever retries remain.
    Terminal,
    /// Wait for a service without spending a retry: back to retry with `started_on` cleared, so
    /// the next fetch does not count an attempt, after the delay in `$5` (seconds, or NULL for
    /// the queue's retry delay), keeping the expiry the job was sent with.
    Postpone,
}

/// The parameter of a postponing statement that holds its delay in seconds, or NULL.
const POSTPONE_DELAY: &str = "$5::float8";

/// The CTEs that fail the jobs matching `predicate`, ending with `results`. `output` is an
/// expression over the deleted row.
pub(crate) fn fail_body(
    schema: &SchemaName,
    table: &str,
    predicate: &str,
    output: &str,
    mode: FailMode,
) -> String {
    let carried = CARRIED_COLUMNS.join(", ");
    let shifted_expiry = "r.next_start_after + (keep_until - start_after)";
    let (can_retry, keeps_start, started_on, expiry) = match mode {
        FailMode::Retry => (
            "retry_count < retry_limit",
            "retry_count = retry_limit",
            "started_on",
            shifted_expiry,
        ),
        FailMode::Terminal => (
            "false",
            "true",
            "started_on",
            shifted_expiry,
        ),
        FailMode::Postpone => ("true", "false", "NULL", "keep_until"),
    };
    let asked_delay = if mode == FailMode::Postpone {
        format!(
            "WHEN {POSTPONE_DELAY} IS NOT NULL THEN {schema}.job_now() + {POSTPONE_DELAY} * interval '1s'"
        )
    } else {
        String::new()
    };
    let retried_columns = CARRIED_COLUMNS
        .map(|column| {
            if column == "started_on" {
                started_on
            } else {
                column
            }
        })
        .join(", ");
    let target = format!(
        "{schema}.{table} ({carried}, state, start_after, completed_on, keep_until, output, heartbeat_on)"
    );
    format!(
        "deleted_jobs AS (
      DELETE FROM {schema}.{table}
      WHERE {predicate}
      RETURNING *
    ),
    retried_jobs AS (
      INSERT INTO {target}
      SELECT {retried_columns},
        CASE WHEN {can_retry} THEN {RETRY} ELSE {FAILED} END::{schema}.job_state,
        r.next_start_after,
        CASE WHEN {can_retry} THEN NULL ELSE {schema}.job_now() END,
        {expiry},
        {output},
        NULL
      FROM deleted_jobs, LATERAL (
        SELECT CASE
          {asked_delay}
          WHEN {keeps_start} THEN start_after
          WHEN NOT retry_backoff THEN {schema}.job_now() + retry_delay * interval '1s'
          ELSE {schema}.job_now() + LEAST(
            retry_delay_max,
            GREATEST(retry_delay, 1) * (
              2 ^ LEAST(16, retry_count + 1) / 2 +
              2 ^ LEAST(16, retry_count + 1) / 2 * random()
            )
          ) * interval '1s'
        END AS next_start_after
      ) r
      ON CONFLICT DO NOTHING
      RETURNING *
    ),
    failed_jobs AS (
      INSERT INTO {target}
      SELECT {carried}, {FAILED}::{schema}.job_state, start_after, {schema}.job_now(), keep_until, {output}, NULL
      FROM deleted_jobs
      WHERE id NOT IN (SELECT id FROM retried_jobs)
      RETURNING *
    ),
    results AS (
      SELECT * FROM retried_jobs
      UNION ALL
      SELECT * FROM failed_jobs
    ),
    dead_letters AS (
      INSERT INTO {schema}.job (
        name, priority, data, retry_limit, retry_backoff, retry_delay, start_after, created_on, keep_until,
        deletion_seconds, expire_seconds, singleton_key, group_id, group_tier, heartbeat_seconds, policy,
        dead_letter, retry_delay_max, source_name, source_id, source_created_on, source_retry_count,
        source_output, source_root_id, trace_context
      )
      SELECT
        r.dead_letter, r.priority, r.data, q.retry_limit, q.retry_backoff, q.retry_delay,
        {schema}.job_now(), {schema}.job_now(), {schema}.job_now() + q.retention_seconds * interval '1s',
        q.deletion_seconds, q.expire_seconds, r.singleton_key, r.group_id, r.group_tier, q.heartbeat_seconds,
        CASE WHEN q.policy = {KEY_STRICT_FIFO} AND r.singleton_key IS NULL THEN NULL ELSE q.policy END,
        q.dead_letter, q.retry_delay_max, r.name, r.id, r.created_on, r.retry_count, r.output,
        COALESCE(r.source_root_id, r.id), r.trace_context
      FROM results r
      JOIN {schema}.queue q ON q.name = r.dead_letter
      WHERE r.state = {FAILED}
      ON CONFLICT DO NOTHING
    )"
    )
}

/// `$1` queue, `$2` id.
pub(crate) fn get_job(schema: &SchemaName, table: &str) -> String {
    format!(
        "SELECT {JOB_COLUMNS}, {DETAIL_COLUMNS}
    FROM {schema}.{table} j
    WHERE j.name = $1 AND j.id = $2"
    )
}

pub(crate) fn database_epoch_millis(schema: &SchemaName) -> String {
    format!("SELECT (extract(epoch FROM {schema}.job_now()) * 1000)::bigint")
}

/// `$1` queue, `$2` ids. Refreshes the heartbeat of active jobs. Returns `count`.
pub(crate) fn touch_jobs(schema: &SchemaName, table: &str, fenced: bool) -> String {
    let fence = fence_if(fenced, 3);
    format!(
        "WITH results AS (
      UPDATE {schema}.{table}
      SET heartbeat_on = {schema}.job_now()
      WHERE name = $1
        AND id = ANY($2::uuid[])
        AND state = {ACTIVE}
        {fence}
      RETURNING id
    )
    {SETTLED_COUNT_AND_IDS}"
    )
}

/// `$1` queue, `$2` ids, `$3` progress, `$4` attempts when `fenced`. Stores the progress of active
/// jobs under its key of their output, keeping what a failed attempt left there, and refreshes
/// their heartbeat. Returns `count` and `ids`.
pub(crate) fn progress_jobs(schema: &SchemaName, table: &str, fenced: bool) -> String {
    let fence = fence_if(fenced, 4);
    format!(
        "WITH results AS (
      UPDATE {schema}.{table}
      SET output = COALESCE(output, '{{}}'::jsonb) || jsonb_build_object('{PROGRESS_KEY}', $3::jsonb),
        heartbeat_on = {schema}.job_now()
      WHERE name = $1
        AND id = ANY($2::uuid[])
        AND state = {ACTIVE}
        {fence}
      RETURNING id
    )
    {SETTLED_COUNT_AND_IDS}"
    )
}

/// `$1` queue. Milliseconds until the next deferred job becomes ready, if there is one.
pub(crate) fn next_deferred_delay(schema: &SchemaName, table: &str) -> String {
    format!(
        "SELECT CEIL(EXTRACT(EPOCH FROM (MIN(start_after) - {schema}.job_now())) * 1000)::bigint
    FROM {schema}.{table}
    WHERE name = $1
      AND state IN ({CREATED}, {RETRY})
      AND NOT blocked
      AND start_after > {schema}.job_now()"
    )
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::domain::{Backoff, StartAfter};

    #[test]
    fn payload_leaves_out_what_was_not_set() {
        let payload = job_payload(None, &SendOptions::default(), None);
        assert_eq!(payload, json!({}));
    }

    #[test]
    fn payload_uses_the_keys_the_insert_reads() {
        let options = SendOptions::builder()
            .priority(3)
            .start_after(StartAfter::Delay(Duration::from_secs(
                2,
            )))
            .singleton_key("k")
            .singleton(Duration::from_secs(60))
            .group(JobGroup::with_tier("tenant", "gold"))
            .backoff(Backoff::Exponential {
                max_delay: Some(Duration::from_secs(30)),
            })
            .build()
            .unwrap();
        let payload = job_payload(
            Some(&json!({"a": 1})),
            &options,
            Some(60),
        );
        assert_eq!(
            payload,
            json!({
                "data": {"a": 1},
                "priority": 3,
                "startAfter": "2000 milliseconds",
                "singletonKey": "k",
                "singletonSeconds": 60,
                "singletonOffset": 60,
                "groupId": "tenant",
                "groupTier": "gold",
                "retryBackoff": true,
                "retryDelayMax": 30
            })
        );
    }

    #[test]
    fn notify_is_only_added_when_asked() {
        let name = QueueName::try_from("q").unwrap();
        let schema = SchemaName::default();
        assert!(!insert_jobs(&schema, "job_common", &name, false).contains("pg_notify"));
        assert!(insert_jobs(&schema, "job_common", &name, true).contains("pg_notify"));
    }
}

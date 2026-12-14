use chrono::SecondsFormat;
use serde_json::{Map, Value, json};

use super::{RETAINED_STATES, notify::channel, sql::literal};
use crate::domain::{
    JobGroup, QueueName, QueuePolicy, SchemaName, SendOptions, StartAfter, Throttle,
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
      j.source_name, j.source_id, j.source_retry_count, j.source_output";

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
    let seconds =
        |duration: Option<std::time::Duration>| duration.map(|value| json!(value.as_secs()));
    let start_after = options.start_after.map(|start| match start {
        StartAfter::At(instant) => json!(instant.to_rfc3339_opts(SecondsFormat::Micros, true)),
        StartAfter::Delay(delay) => json!(format!(
            "{} milliseconds",
            delay.as_millis()
        )),
    });
    let group = options.group.as_ref();
    [
        ("id", options.id.map(|id| json!(id))),
        ("data", data.cloned()),
        (
            "priority",
            options.priority.map(|priority| json!(priority)),
        ),
        ("startAfter", start_after),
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
            "expireInSeconds",
            seconds(settings.expire_in),
        ),
        (
            "deleteAfterSeconds",
            seconds(settings.delete_after),
        ),
        (
            "retentionSeconds",
            seconds(settings.retention),
        ),
        (
            "retryLimit",
            settings.retry_limit.map(|limit| json!(limit)),
        ),
        (
            "retryDelay",
            seconds(settings.retry_delay),
        ),
        (
            "retryBackoff",
            settings
                .backoff
                .map(|backoff| json!(backoff.is_exponential())),
        ),
        (
            "retryDelayMax",
            settings
                .backoff
                .and_then(|backoff| backoff.max_delay())
                .map(|max| json!(max.as_secs())),
        ),
        (
            "heartbeatSeconds",
            seconds(settings.heartbeat),
        ),
        (
            "deadLetter",
            settings
                .dead_letter
                .as_ref()
                .map(|name| json!(name.as_str())),
        ),
    ]
    .into_iter()
    .filter_map(|(key, value)| value.map(|present| (key.to_string(), present)))
    .collect::<Map<String, Value>>()
    .into()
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
    let (marker_column, marker_value) = match upsert_by_key {
        true => (", upsert_by_key", ", true"),
        false => ("", ""),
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
    match notify {
        false => format!("WITH ins AS ({insert}) SELECT id FROM ins"),
        true => format!(
            "WITH ins AS ({insert}),
    notified AS (
      SELECT pg_notify({channel}, CASE
          WHEN bool_or(start_after <= {schema}.job_now()) THEN {queue}
          ELSE {queue} || '|' || CEIL(EXTRACT(EPOCH FROM (MIN(start_after) - {schema}.job_now())) * 1000)::bigint
        END)
      FROM ins
      HAVING bool_or(start_after <= {schema}.job_now() + interval '30 seconds')
    )
    SELECT id FROM ins WHERE (SELECT count(*) FROM notified) >= 0",
            channel = channel(schema)
        ),
    }
}

/// What a fetch asks for, besides the queue.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Fetch {
    pub(crate) policy: QueuePolicy,
    pub(crate) limit: u32,
    pub(crate) details: bool,
    pub(crate) ignore_start_after: bool,
    pub(crate) group_limited: bool,
    /// Whether each job's stored trace context comes back too.
    pub(crate) trace_context: bool,
}

/// Claims up to `limit` jobs that are ready and marks them active. `$1` and `$2` the priority
/// range, `$3` the default group limit, `$4` the per-tier limits as JSON, `$5` groups to skip;
/// every one may be NULL. Group limits count only when `group_limited`.
pub(crate) fn fetch_next_jobs(
    schema: &SchemaName,
    table: &str,
    name: &QueueName,
    fetch: Fetch,
) -> String {
    let queue = literal(name.as_str());
    let started = if !fetch.ignore_start_after {
        format!("AND j.start_after <= {schema}.job_now()")
    } else {
        Default::default()
    };
    let one_per_key = matches!(
        fetch.policy,
        QueuePolicy::Singleton | QueuePolicy::Stately
    );
    let policy_filter = match fetch.policy {
        QueuePolicy::Singleton | QueuePolicy::Stately => format!(
            "AND NOT EXISTS (
            SELECT 1 FROM {schema}.{table} running
            WHERE running.name = j.name
              AND running.state = 'active'
              AND running.policy = '{policy}'
              AND COALESCE(running.singleton_key, '') = COALESCE(j.singleton_key, ''))",
            policy = fetch.policy
        ),
        QueuePolicy::KeyStrictFifo => format!(
            "AND j.id IN (
            SELECT DISTINCT ON (h.singleton_key) h.id
            FROM {schema}.{table} h
            WHERE h.name = {queue}
              AND h.state < 'active'
              AND NOT h.blocked
              AND h.policy = 'key_strict_fifo'
              AND h.start_after <= {schema}.job_now()
            ORDER BY h.singleton_key, h.state DESC, h.created_on, h.id)
          AND NOT EXISTS (
            SELECT 1 FROM {schema}.{table} b
            WHERE b.name = j.name
              AND b.singleton_key = j.singleton_key
              AND b.state IN ('active', 'retry', 'failed')
              AND b.policy = 'key_strict_fifo'
              AND b.id <> j.id)"
        ),
        QueuePolicy::Standard | QueuePolicy::Short | QueuePolicy::Exclusive => String::new(),
    };
    let rank = if one_per_key {
        "row_number() OVER (PARTITION BY singleton_key ORDER BY priority DESC, created_on)"
    } else {
        "1"
    };
    let group_limit = "COALESCE(($4::text::jsonb ->> j.group_tier)::int, $3::int)";
    let (group_counts, group_column, group_filter, group_rank, group_check) = match fetch
        .group_limited
    {
        true => (
            format!(
                "active_groups AS MATERIALIZED (
      SELECT COALESCE(jsonb_object_agg(group_id, running), '{{}}'::jsonb) AS counts
      FROM (
        SELECT group_id, count(*)::int AS running
        FROM {schema}.{table}
        WHERE name = {queue} AND state = 'active' AND group_id IS NOT NULL
        GROUP BY group_id
      ) running_groups
    ),
    "
            ),
            ", j.group_tier, COALESCE(((SELECT counts FROM active_groups) ->> j.group_id)::int, 0) AS group_running",
            format!(
                "AND (j.group_id IS NULL
          OR COALESCE(((SELECT counts FROM active_groups) ->> j.group_id)::int, 0) < {group_limit})"
            ),
            ", row_number() OVER (PARTITION BY group_id ORDER BY priority DESC, created_on) AS group_rank, group_running, group_tier",
            "AND (j.group_id IS NULL OR ranked.group_running + ranked.group_rank <= COALESCE(($4::text::jsonb ->> ranked.group_tier)::int, $3::int))",
        ),
        false => (String::new(), "", String::new(), "", ""),
    };
    let columns = [
        Some(JOB_COLUMNS),
        fetch.details.then_some(DETAIL_COLUMNS),
        fetch.trace_context.then_some("j.trace_context"),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>()
    .join(", ");
    format!(
        "WITH {group_counts}next AS (
      SELECT j.id, j.singleton_key, j.group_id, j.priority, j.created_on{group_column}
      FROM {schema}.{table} j
      WHERE j.name = {queue}
        AND j.state < 'active'
        AND NOT j.blocked
        AND NOT EXISTS (SELECT 1 FROM {schema}.queue pq WHERE pq.name = {queue} AND pq.paused_on IS NOT NULL)
        {started}
        AND ($1::int IS NULL OR j.priority >= $1)
        AND ($2::int IS NULL OR j.priority <= $2)
        AND ($5::text[] IS NULL OR j.group_id IS NULL OR NOT j.group_id = ANY($5))
        {group_filter}
        {policy_filter}
      ORDER BY j.priority DESC, j.created_on
      LIMIT {limit}
      FOR UPDATE OF j SKIP LOCKED
    ),
    ranked AS (
      SELECT id, group_id, {rank} AS rank{group_rank} FROM next
    ),
    claimed AS (
      UPDATE {schema}.{table} j SET
        state = 'active',
        started_on = {schema}.job_now(),
        heartbeat_on = {schema}.job_now(),
        retry_count = CASE WHEN j.started_on IS NOT NULL THEN j.retry_count + 1 ELSE j.retry_count END
      FROM ranked
      WHERE j.name = {queue} AND j.id = ranked.id AND ranked.rank = 1
        {group_check}
      RETURNING {columns}, j.priority AS claim_priority, j.created_on AS claim_created_on
    )
    SELECT * FROM claimed ORDER BY claim_priority DESC, claim_created_on",
        limit = fetch.limit
    )
}

/// The tail of every settle statement: how many rows `results` holds, and their ids.
const SETTLED_COUNT_AND_IDS: &str =
    "SELECT count(*), COALESCE(array_agg(id), '{}'::uuid[]) AS ids FROM results";

/// Limits a statement to the attempts in parameter `param`: `id:retry_count` keys of active jobs.
pub(crate) fn attempt_fence(param: u8) -> String {
    format!(
        "AND state = 'active' AND (id::text || ':' || retry_count::text) = ANY(${param}::text[])"
    )
}

fn fence_if(fenced: bool, param: u8) -> String {
    match fenced {
        true => attempt_fence(param),
        false => String::new(),
    }
}

/// `$1` queue, `$2` ids, `$3` output, `$4` attempts when `fenced`. With `include_queued`, jobs not
/// yet started complete too, and lose any pending dependency. Returns `count` and `ids`.
pub(crate) fn complete_jobs(
    schema: &SchemaName,
    table: &str,
    include_queued: bool,
    fenced: bool,
) -> String {
    let (blocked, pending, states) = match include_queued {
        true => ("false", "0", "state < 'completed'"),
        false => (
            "blocked",
            "pending_dependencies",
            "state = 'active'",
        ),
    };
    let fence = fence_if(fenced, 4);
    format!(
        "WITH results AS (
      UPDATE {schema}.{table}
      SET completed_on = {schema}.job_now(),
        state = 'completed',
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
        state = 'cancelled'
      WHERE name = $1
        AND id = ANY($2::uuid[])
        AND state < 'completed'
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
        state = 'created',
        upsert_by_key = NULL,
        start_after = GREATEST(j.start_after, {schema}.job_now()),
        keep_until = GREATEST(j.start_after, {schema}.job_now()) + (j.keep_until - j.start_after)
      FROM (
        SELECT id, completed_on FROM {schema}.{table}
        WHERE name = $1 AND id = ANY($2::uuid[]) AND state = 'cancelled'
      ) r
      WHERE j.name = $1 AND j.id = r.id AND j.state = 'cancelled'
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
      SET state = 'retry',
        retry_limit = retry_limit + 1,
        completed_on = NULL,
        start_after = GREATEST(start_after, {schema}.job_now()),
        keep_until = GREATEST(start_after, {schema}.job_now()) + (keep_until - start_after)
      WHERE name = $1
        AND id = ANY($2::uuid[])
        AND state = 'failed'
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
        "name = $1 AND id = ANY($2::uuid[]) AND state < 'completed' {}",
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
        state = 'completed',
        output = o.output
      FROM outputs o
      WHERE j.name = $1
        AND j.id = o.id
        AND j.state = 'active'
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
        "name = $1 AND (id, retry_count) IN (SELECT id, retry_count FROM outputs) AND state = 'active'",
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
}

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
    let (can_retry, keeps_start) = match mode {
        FailMode::Retry => (
            "retry_count < retry_limit",
            "retry_count = retry_limit",
        ),
        FailMode::Terminal => ("false", "true"),
    };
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
      SELECT {carried},
        CASE WHEN {can_retry} THEN 'retry' ELSE 'failed' END::{schema}.job_state,
        r.next_start_after,
        CASE WHEN {can_retry} THEN NULL ELSE {schema}.job_now() END,
        r.next_start_after + (keep_until - start_after),
        {output},
        NULL
      FROM deleted_jobs, LATERAL (
        SELECT CASE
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
      SELECT {carried}, 'failed'::{schema}.job_state, start_after, {schema}.job_now(), keep_until, {output}, NULL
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
        CASE WHEN q.policy = 'key_strict_fifo' AND r.singleton_key IS NULL THEN NULL ELSE q.policy END,
        q.dead_letter, q.retry_delay_max, r.name, r.id, r.created_on, r.retry_count, r.output,
        COALESCE(r.source_root_id, r.id), r.trace_context
      FROM results r
      JOIN {schema}.queue q ON q.name = r.dead_letter
      WHERE r.state = 'failed'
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
        AND state = 'active'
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
      AND state IN ('created', 'retry')
      AND NOT blocked
      AND start_after > {schema}.job_now()"
    )
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::domain::Backoff;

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

    #[test]
    fn singleton_fetch_takes_one_job_per_key() {
        let fetch = Fetch {
            policy: QueuePolicy::Singleton,
            limit: 5,
            details: false,
            ignore_start_after: false,
            group_limited: false,
            trace_context: false,
        };
        let sql = fetch_next_jobs(
            &SchemaName::default(),
            "job_common",
            &QueueName::try_from("q").unwrap(),
            fetch,
        );
        assert!(sql.contains("PARTITION BY singleton_key"));
        assert!(sql.contains("running.policy = 'singleton'"));
    }
}

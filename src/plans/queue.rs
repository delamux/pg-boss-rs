use std::time::Duration;

use serde_json::{Map, Value, json};

use super::sql::{ACTIVE, BAM_COMPLETED, RETAINED_STATES, literal, locked};
use crate::domain::{
    Patch, QueueName, QueueOptions, QueueSettings, SchemaName, UpdateQueueOptions,
};

pub(crate) const DELETION_BATCH_SIZE: u32 = 10_000;
const MAX_UUID: &str = "ffffffff-ffff-ffff-ffff-ffffffffffff";

pub(crate) fn create_queue(
    schema: &SchemaName,
    name: &QueueName,
    options: &QueueOptions,
) -> String {
    let mut payload = settings_json(options.settings());
    payload.insert(
        "policy".into(),
        json!(options.policy().as_str()),
    );
    payload.insert(
        "partition".into(),
        json!(options.partition()),
    );
    let statement = format!(
        "SELECT {schema}.create_queue({}, {}::jsonb)",
        literal(name.as_str()),
        literal(&Value::Object(payload).to_string())
    );
    locked(
        schema,
        [statement],
        Some("create-queue"),
    )
}

pub(crate) fn update_payload(options: &UpdateQueueOptions) -> Value {
    let mut payload = settings_json(options.settings());
    patch_into(
        &mut payload,
        "deadLetter",
        options.dead_letter().map(|name| json!(name.as_str())),
    );
    patch_into(
        &mut payload,
        "heartbeatSeconds",
        options
            .heartbeat()
            .map(|interval| json!(interval.as_secs())),
    );
    Value::Object(payload)
}

pub(crate) fn update_queue(schema: &SchemaName) -> String {
    format!(
        "WITH options as (SELECT $2::jsonb as data)
    UPDATE {schema}.queue SET
      retry_limit = COALESCE((o.data->>'retryLimit')::int, retry_limit),
      retry_delay = COALESCE((o.data->>'retryDelay')::int, retry_delay),
      retry_backoff = COALESCE((o.data->>'retryBackoff')::bool, retry_backoff),
      retry_delay_max = CASE WHEN (o.data -> 'retryDelayMax') IS NOT NULL
        THEN (o.data->>'retryDelayMax')::int
        ELSE retry_delay_max END,
      expire_seconds = COALESCE((o.data->>'expireInSeconds')::int, expire_seconds),
      retention_seconds = COALESCE((o.data->>'retentionSeconds')::int, retention_seconds),
      deletion_seconds = COALESCE((o.data->>'deleteAfterSeconds')::int, deletion_seconds),
      warning_queued = COALESCE((o.data->>'warningQueueSize')::int, warning_queued),
      heartbeat_seconds = CASE WHEN (o.data -> 'heartbeatSeconds') IS NOT NULL
        THEN (o.data->>'heartbeatSeconds')::int
        ELSE heartbeat_seconds END,
      notify = COALESCE((o.data->>'notify')::bool, notify),
      dead_letter = CASE WHEN (o.data -> 'deadLetter') IS NOT NULL
        THEN o.data->>'deadLetter'
        ELSE dead_letter END,
      updated_on = {schema}.job_now()
    FROM options o
    WHERE name = $1"
    )
}

pub(crate) fn get_queues(schema: &SchemaName) -> String {
    format!(
        "SELECT
      q.name, q.policy, q.retry_limit, q.retry_delay, q.retry_backoff, q.retry_delay_max,
      q.expire_seconds, q.retention_seconds, q.deletion_seconds, q.partition, q.heartbeat_seconds,
      q.notify, q.paused_on, q.dead_letter, q.deferred_count, q.blocked_count, q.warning_queued,
      q.queued_count, q.ready_count, q.active_count, q.failed_count, q.total_count,
      q.created_delta, q.completed_delta, q.failed_delta, q.delta_seconds, q.delta_on,
      q.wait_bins, q.run_bins, q.ready_oldest_seconds, q.singletons_active,
      q.table_name, q.created_on, q.updated_on
    FROM {schema}.queue q
    WHERE ($1::text[] IS NULL OR q.name = ANY($1::text[]))
      AND ($2::text IS NULL OR q.name > $2::text)
    ORDER BY q.name
    LIMIT $3"
    )
}

pub(crate) fn pause_queue(schema: &SchemaName) -> String {
    format!(
        "UPDATE {schema}.queue SET paused_on = COALESCE(paused_on, {schema}.job_now())
    WHERE name = $1
    RETURNING name"
    )
}

/// Name and pause time of each paused queue among $1.
pub(crate) fn paused_queues(schema: &SchemaName) -> String {
    format!(
        "SELECT name, paused_on FROM {schema}.queue WHERE name = ANY($1) AND paused_on IS NOT NULL"
    )
}

pub(crate) fn resume_queue(schema: &SchemaName) -> String {
    format!(
        "UPDATE {schema}.queue SET paused_on = NULL
    WHERE name = $1
    RETURNING notify"
    )
}

pub(crate) fn dead_letter_referrer(schema: &SchemaName) -> String {
    format!(
        "(SELECT name, 'queue' AS kind FROM {schema}.queue WHERE dead_letter = $1 AND name <> $1 LIMIT 1)
    UNION ALL
    (SELECT name, 'job' AS kind FROM {schema}.job WHERE dead_letter = $1 AND name <> $1 LIMIT 1)
    LIMIT 1"
    )
}

pub(crate) fn delete_queue(schema: &SchemaName, name: &QueueName) -> String {
    let queue = literal(name.as_str());
    let statement = format!(
        "DO $$
      DECLARE
        v_table text;
        v_partition bool;
      BEGIN
        SELECT table_name, partition FROM {schema}.queue WHERE name = {queue} INTO v_table, v_partition;
        IF NOT FOUND THEN
          RETURN;
        END IF;

        IF v_partition AND to_regclass(format('{schema}.%I', v_table)) IS NOT NULL THEN
          EXECUTE format('LOCK TABLE {schema}.job_common, {schema}.%I, {schema}.job IN ACCESS EXCLUSIVE MODE NOWAIT', v_table);
        END IF;

        PERFORM {schema}.delete_queue({queue});

        IF v_partition THEN
          DELETE FROM {schema}.bam WHERE table_name = v_table AND status <> {BAM_COMPLETED};
        END IF;
      END $$"
    );
    locked(
        schema,
        [statement],
        Some("delete-queue"),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JobSelection {
    Queued,
    Stored,
    All,
}

impl JobSelection {
    fn predicate(self) -> String {
        match self {
            JobSelection::Queued => format!("state < {ACTIVE}"),
            JobSelection::Stored => format!("state > {ACTIVE}"),
            JobSelection::All => "true".to_string(),
        }
    }
}

pub(crate) fn delete_jobs_batch(
    schema: &SchemaName,
    table: &str,
    name: &QueueName,
    selection: JobSelection,
    after: Option<crate::domain::JobId>,
) -> String {
    let queue = literal(name.as_str());
    let cursor = after
        .map(|id| format!("AND id > '{id}'::uuid"))
        .unwrap_or_default();
    let held = format!(
        "{} AND completed_on <= (SELECT retained_on FROM {schema}.queue WHERE name = {queue})",
        RETAINED_STATES
    );
    format!(
        "WITH edge AS (
      SELECT id
      FROM {schema}.{table}
      WHERE name = {queue} {cursor}
      ORDER BY id
      OFFSET {offset}
      LIMIT 1
    ),
    removed AS (
      DELETE FROM {schema}.{table}
      WHERE name = {queue} {cursor}
        AND id <= COALESCE((SELECT id FROM edge), '{MAX_UUID}'::uuid)
        AND {predicate}
      RETURNING state, completed_on
    )
    SELECT
      (SELECT id FROM edge) AS walk_cursor,
      (SELECT count(*) FROM removed)::int AS deleted,
      (SELECT count(*) FROM removed WHERE {held})::int AS deleted_retained",
        offset = DELETION_BATCH_SIZE - 1,
        predicate = selection.predicate()
    )
}

pub(crate) fn truncate_table(schema: &SchemaName, table: &str) -> String {
    format!("TRUNCATE {schema}.{table}")
}

/// Which queues' cached counts [`zero_queue_stats`] resets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ZeroedQueues {
    /// Every queue.
    All,
    /// The queue named by `$1`.
    One,
}

/// The cached counts of queues whose table was just truncated, written without counting: they are
/// zero. The throughput counters are the monitor's and are left alone. `retained_on` moves up to
/// the monitor's lagged window end, since a transaction that began before the truncate stamps a
/// completion with its start.
pub(crate) fn zero_queue_stats(schema: &SchemaName, queues: ZeroedQueues) -> String {
    let only = match queues {
        ZeroedQueues::All => "",
        ZeroedQueues::One => "WHERE name = $1",
    };
    format!(
        "UPDATE {schema}.queue SET
      deferred_count = 0,
      blocked_count = 0,
      queued_count = 0,
      ready_count = 0,
      active_count = 0,
      failed_count = 0,
      total_count = 0,
      retained_count = 0,
      retained_on = ({schema}.job_now() - interval '{lag} seconds'),
      singletons_active = NULL,
      monitor_on = {schema}.job_now()
    FROM (
      SELECT name
      FROM {schema}.queue
      {only}
      ORDER BY name FOR NO KEY UPDATE
    ) q
    WHERE queue.name = q.name",
        lag = super::supervise::DELTA_LAG_SECONDS,
    )
}

pub(crate) fn reduce_retained_count(schema: &SchemaName) -> String {
    format!(
        "UPDATE {schema}.queue
    SET retained_count = CASE WHEN retained_count IS NULL THEN NULL ELSE GREATEST(retained_count - $2::bigint, 0) END,
      total_count = GREATEST(total_count - $3::bigint, 0)
    WHERE name = $1"
    )
}

fn settings_json(settings: &QueueSettings) -> Map<String, Value> {
    let seconds = |duration: Option<Duration>| duration.map(|value| json!(value.as_secs()));
    [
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
            settings.backoff.map(|backoff| {
                backoff
                    .max_delay()
                    .map_or(Value::Null, |max| json!(max.as_secs()))
            }),
        ),
        (
            "expireInSeconds",
            seconds(settings.expire_in),
        ),
        (
            "retentionSeconds",
            seconds(settings.retention),
        ),
        (
            "deleteAfterSeconds",
            seconds(settings.delete_after),
        ),
        (
            "warningQueueSize",
            settings.warning_queue_size.map(|size| json!(size)),
        ),
        (
            "notify",
            settings.notify.map(|notify| json!(notify)),
        ),
        (
            "deadLetter",
            settings
                .dead_letter
                .as_ref()
                .map(|name| json!(name.as_str())),
        ),
        (
            "heartbeatSeconds",
            seconds(settings.heartbeat),
        ),
    ]
    .into_iter()
    .filter_map(|(key, value)| value.map(|present| (key.to_string(), present)))
    .collect()
}

fn patch_into(payload: &mut Map<String, Value>, key: &str, patch: Patch<Value>) {
    match patch {
        Patch::Keep => {}
        Patch::Set(value) => {
            payload.insert(key.to_string(), value);
        }
        Patch::Clear => {
            payload.insert(key.to_string(), Value::Null);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{Backoff, QueuePolicy};

    #[test]
    fn create_queue_sends_only_the_options_that_were_set() {
        let options = QueueOptions::builder()
            .policy(QueuePolicy::Short)
            .retry_limit(5)
            .backoff(Backoff::Exponential {
                max_delay: Some(Duration::from_secs(60)),
            })
            .build()
            .unwrap();
        let sql = create_queue(
            &SchemaName::default(),
            &QueueName::try_from("emails").unwrap(),
            &options,
        );
        assert!(sql.contains("pgboss.create_queue(E'emails'"));
        assert!(sql.contains(r#""retryLimit":5"#));
        assert!(sql.contains(r#""retryBackoff":true"#));
        assert!(sql.contains(r#""retryDelayMax":60"#));
        assert!(sql.contains(r#""policy":"short""#));
        assert!(!sql.contains("expireInSeconds"));
    }

    #[test]
    fn update_payload_writes_null_to_clear_values() {
        let options = UpdateQueueOptions::builder()
            .clear_dead_letter()
            .clear_heartbeat()
            .build()
            .unwrap();
        assert_eq!(
            update_payload(&options),
            json!({"deadLetter": null, "heartbeatSeconds": null})
        );
    }

    #[test]
    fn delete_batch_walks_after_the_cursor() {
        let id = crate::domain::JobId::nil();
        let sql = delete_jobs_batch(
            &SchemaName::default(),
            "job_common",
            &QueueName::try_from("emails").unwrap(),
            JobSelection::Queued,
            Some(id),
        );
        assert!(sql.contains("AND id > '00000000-0000-0000-0000-000000000000'::uuid"));
        assert!(sql.contains("state < 'active'"));
    }
}

use serde_json::{Value, json};

use super::{
    payload,
    sql::{ACTIVE, CREATED, literal},
};
use crate::domain::{JobTarget, JobUpdate, KeyMatch, QueueName, SchemaName};

/// The payload `update_jobs` reads: only the fields that change, plus the target. A cleared
/// setting is written as `null`.
pub(crate) fn job_update_payload(update: &JobUpdate, target: &JobTarget) -> Value {
    let group = update.group.as_ref();
    let (id, key) = match target {
        JobTarget::Id(id) => (Some(json!(id)), None),
        JobTarget::Key(key, _) => (None, Some(json!(key))),
    };
    let own = [
        ("id", id),
        ("singletonKey", key),
        ("data", update.data.clone()),
        (
            "priority",
            update.priority.map(|priority| json!(priority)),
        ),
        (
            "startAfter",
            payload::start_after(update.start_after),
        ),
        (
            "deadLetter",
            payload::patched(update.dead_letter.as_ref().map(|name| json!(name.as_str()))),
        ),
        (
            "heartbeatSeconds",
            payload::patched(
                update
                    .heartbeat
                    .as_ref()
                    .map(|interval| json!(interval.as_secs())),
            ),
        ),
        (
            "groupId",
            payload::patched(group.map(|group| json!(group.id))),
        ),
        (
            "groupTier",
            payload::patched(
                group.map(|group| group.tier.as_ref().map_or(Value::Null, |tier| json!(tier))),
            ),
        ),
    ];
    payload::object(
        own.into_iter().chain(payload::settings_fields(
            &update.settings,
        )),
    )
    .into()
}

/// When `startAfter` is in the payload, the start time it names; otherwise the job's own.
fn new_start_after(schema: &SchemaName) -> String {
    format!(
        "CASE WHEN (o.data -> 'startAfter') IS NOT NULL
      THEN CASE WHEN right(o.data->>'startAfter', 1) = 'Z' OR o.data->>'startAfter' ~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}'
        THEN (o.data->>'startAfter')::timestamptz
        ELSE {schema}.job_now() + (o.data->>'startAfter')::interval END
      ELSE job.start_after END"
    )
}

/// `$1` the update payload. Edits the waiting jobs `target` names and returns their ids. With
/// `notify`, sends one NOTIFY when an edited job can run now, or when the edit set `startAfter`
/// and the job is due within the notify cutoff.
pub(crate) fn update_jobs(
    schema: &SchemaName,
    table: &str,
    name: &QueueName,
    target: &JobTarget,
    notify: bool,
) -> String {
    let queue = literal(name.as_str());
    let (predicate, ordering) = match target {
        JobTarget::Id(_) => ("job.id = (o.data->>'id')::uuid", ""),
        JobTarget::Key(_, KeyMatch::All) => (
            "job.singleton_key = o.data->>'singletonKey'",
            "",
        ),
        JobTarget::Key(_, KeyMatch::Newest) => (
            "job.singleton_key = o.data->>'singletonKey'",
            "ORDER BY job.created_on DESC LIMIT 1",
        ),
        JobTarget::Key(_, KeyMatch::Oldest) => (
            "job.singleton_key = o.data->>'singletonKey'",
            "ORDER BY job.created_on ASC LIMIT 1",
        ),
    };
    let start_after = new_start_after(schema);
    let tail = match notify {
        true => format!(
            ",
    notified AS (
      SELECT pg_notify({channel}, {payload})
      FROM upd, o
      WHERE upd.start_after <= {schema}.job_now() OR (o.data -> 'startAfter') IS NOT NULL
      HAVING {due}
    )
    SELECT id FROM upd WHERE (SELECT count(*) FROM notified) >= 0",
            channel = super::notify::channel(schema),
            payload = super::notify::notify_payload(schema, &queue, "upd.start_after"),
            due = super::notify::notify_due(schema, "upd.start_after"),
        ),
        false => "\n    SELECT id FROM upd".to_string(),
    };
    let set_if_present = |column: &str, key: &str, cast: &str| {
        format!(
            "{column} = CASE WHEN (o.data -> '{key}') IS NOT NULL THEN (o.data->>'{key}'){cast} ELSE job.{column} END"
        )
    };
    let coalesced = |column: &str, key: &str, cast: &str| {
        format!("{column} = COALESCE((o.data->>'{key}'){cast}, job.{column})")
    };
    let assignments = [
        "data = CASE WHEN (o.data -> 'data') IS NOT NULL THEN o.data->'data' ELSE job.data END".to_string(),
        coalesced("priority", "priority", "::int"),
        format!("start_after = {start_after}"),
        format!(
            "keep_until = CASE
          WHEN (o.data -> 'retentionSeconds') IS NOT NULL THEN ({start_after}) + (o.data->>'retentionSeconds')::int * interval '1s'
          WHEN (o.data -> 'startAfter') IS NOT NULL THEN ({start_after}) + (job.keep_until - job.start_after)
          ELSE job.keep_until END"
        ),
        coalesced("expire_seconds", "expireInSeconds", "::int"),
        coalesced("deletion_seconds", "deleteAfterSeconds", "::int"),
        coalesced("retry_limit", "retryLimit", "::int"),
        coalesced("retry_delay", "retryDelay", "::int"),
        coalesced("retry_backoff", "retryBackoff", "::bool"),
        set_if_present("retry_delay_max", "retryDelayMax", "::int"),
        set_if_present("dead_letter", "deadLetter", ""),
        set_if_present("heartbeat_seconds", "heartbeatSeconds", "::int"),
        set_if_present("group_id", "groupId", ""),
        set_if_present("group_tier", "groupTier", ""),
    ]
    .join(",\n        ");
    format!(
        "WITH o AS (SELECT $1::text::jsonb AS data),
    target AS (
      SELECT job.id
      FROM {schema}.{table} job, o
      WHERE job.name = {queue}
        AND job.state < {ACTIVE}
        AND {predicate}
      {ordering}
    ),
    upd AS (
      UPDATE {schema}.{table} job
      SET {assignments}
      FROM o
      WHERE job.id IN (SELECT id FROM target)
        AND job.state < {ACTIVE}
      RETURNING job.id, job.start_after
    ){tail}"
    )
}

/// `$1` queue, `$2` ids. Puts jobs back to created, as if never fetched.
pub(crate) fn restore_jobs(schema: &SchemaName, table: &str) -> String {
    format!(
        "UPDATE {schema}.{table}
    SET state = {CREATED},
      started_on = NULL,
      heartbeat_on = NULL,
      upsert_by_key = NULL
    WHERE name = $1
      AND id = ANY($2::uuid[])"
    )
}

/// `$1` queue, `$2` id, `$3` singleton key, `$4` data containment, `$5` queued only, `$6` and
/// `$7` the (created_on, id) to page after, `$8` limit. Every filter is optional.
pub(crate) fn find_jobs(schema: &SchemaName, table: &str, columns: &str) -> String {
    format!(
        "SELECT {columns}
    FROM {schema}.{table} j
    WHERE j.name = $1
      AND ($2::uuid IS NULL OR j.id = $2)
      AND ($3::text IS NULL OR j.singleton_key = $3)
      AND ($4::jsonb IS NULL OR j.data @> $4)
      AND (NOT $5 OR j.state < {ACTIVE})
      AND ($6::timestamptz IS NULL OR (j.created_on, j.id) > ($6, $7::uuid))
    ORDER BY j.created_on, j.id
    LIMIT $8"
    )
}

/// `$1` queue, `$2` id. The creation time of the job a page continues after.
pub(crate) fn find_anchor(schema: &SchemaName, table: &str) -> String {
    format!("SELECT created_on FROM {schema}.{table} WHERE name = $1 AND id = $2")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::JobId;

    #[test]
    fn a_job_update_payload_carries_only_the_changes_and_the_target() {
        let update = JobUpdate::builder()
            .priority(4)
            .clear_dead_letter()
            .build()
            .unwrap();
        assert_eq!(
            job_update_payload(&update, &JobTarget::key("k")),
            json!({"singletonKey": "k", "priority": 4, "deadLetter": null})
        );
    }

    #[test]
    fn clearing_a_group_clears_its_tier_too() {
        let update = JobUpdate::builder().clear_group().build().unwrap();
        let payload = job_update_payload(&update, &JobTarget::Id(JobId::nil()));
        assert_eq!(payload["groupId"], Value::Null);
        assert_eq!(payload["groupTier"], Value::Null);
    }
}

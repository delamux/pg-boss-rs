use crate::domain::SchemaName;

const COLUMNS: &str = "event, name, created_on, updated_on";

/// `$1` event, `$2` queue.
pub(crate) fn subscribe(schema: &SchemaName) -> String {
    format!(
        "INSERT INTO {schema}.subscription (event, name, created_on, updated_on)
    VALUES ($1, $2, {schema}.job_now(), {schema}.job_now())
    ON CONFLICT (event, name) DO UPDATE SET updated_on = {schema}.job_now()"
    )
}

/// `$1` event, `$2` queue.
pub(crate) fn unsubscribe(schema: &SchemaName) -> String {
    format!("DELETE FROM {schema}.subscription WHERE event = $1 AND name = $2")
}

/// `$1` event. The queues subscribed to it.
pub(crate) fn queues_for_event(schema: &SchemaName) -> String {
    format!("SELECT name FROM {schema}.subscription WHERE event = $1 ORDER BY name")
}

/// `$1` event filter, `$2` and `$3` the (event, name) to page after, `$4` limit. Every filter is
/// optional.
pub(crate) fn get_subscriptions(schema: &SchemaName) -> String {
    format!(
        "SELECT {COLUMNS} FROM {schema}.subscription
    WHERE ($1::text IS NULL OR event = $1)
      AND ($2::text IS NULL OR (event, name) > ($2::text, $3::text))
    ORDER BY event, name
    LIMIT $4"
    )
}

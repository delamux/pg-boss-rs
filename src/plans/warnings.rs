use crate::domain::SchemaName;

/// `$1` type, `$2` message, `$3` data as JSON text.
pub(crate) fn insert_warning(schema: &SchemaName) -> String {
    format!(
        "INSERT INTO {schema}.warning (type, message, data, created_on)
    VALUES ($1, $2, $3::text::jsonb, {schema}.job_now())"
    )
}

/// `$1` type or NULL, `$2` limit, `$3` the warning to page after or NULL. Newest first.
pub(crate) fn get_warnings(schema: &SchemaName) -> String {
    format!(
        "SELECT id, type, message, data, created_on
    FROM {schema}.warning
    WHERE ($1::text IS NULL OR type = $1)
      AND ($3::uuid IS NULL
        OR (created_on, id) < ((SELECT created_on FROM {schema}.warning WHERE id = $3::uuid), $3::uuid))
    ORDER BY created_on DESC, id DESC
    LIMIT $2"
    )
}

/// `$1` id. Whether the warning still exists.
pub(crate) fn warning_exists(schema: &SchemaName) -> String {
    format!("SELECT EXISTS (SELECT 1 FROM {schema}.warning WHERE id = $1::uuid)")
}

/// Deletes warnings older than `days`.
pub(crate) fn delete_old_warnings(schema: &SchemaName, days: u32) -> String {
    format!(
        "DELETE FROM {schema}.warning
    WHERE created_on < {schema}.job_now() - interval '{days} days'"
    )
}

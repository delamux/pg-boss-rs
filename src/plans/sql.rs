use crate::domain::SchemaName;

const LOCK_TIMEOUT_MS: u32 = 30_000;
const IDLE_IN_TRANSACTION_TIMEOUT_MS: u32 = 30_000;

/// The session the connection runs on. Returns `pg_backend_pid()`.
pub(crate) const SESSION_ID: &str = "SELECT pg_backend_pid()";

/// Opens a transactional batch on the connection: returns its session, and when `$1` names a
/// setting, bounds this transaction with it at `$2` milliseconds, keeping a tighter bound the
/// connection already has.
pub(crate) const OPEN_BATCH: &str = "SELECT pg_backend_pid(), CASE WHEN $1::text IS NULL THEN NULL \
ELSE set_config($1, LEAST($2::bigint, NULLIF((SELECT s.setting::bigint FROM pg_settings s \
WHERE s.name = $1), 0))::text, true) END";

pub(crate) fn literal(value: &str) -> String {
    format!(
        "E'{}'",
        value.replace('\\', "\\\\").replace('\'', "''")
    )
}

pub(crate) fn advisory_lock_key(schema: &SchemaName, key: Option<&str>) -> String {
    format!(
        "('x' || encode(sha224((current_database() || '.pgboss.{configured}{key}')::bytea), 'hex'))::bit(64)::bigint",
        configured = schema.as_str(),
        key = key.unwrap_or_default()
    )
}

pub(crate) fn locked<I>(schema: &SchemaName, statements: I, key: Option<&str>) -> String
where
    I: IntoIterator<Item = String>,
{
    let lock = format!(
        "SELECT pg_advisory_xact_lock({})",
        advisory_lock_key(schema, key)
    );
    transaction(std::iter::once(lock).chain(statements))
}

/// Per-transaction timeouts every locked transaction sets.
pub(crate) fn session_limits() -> String {
    format!(
        "SET LOCAL lock_timeout = {LOCK_TIMEOUT_MS};\nSET LOCAL idle_in_transaction_session_timeout = {IDLE_IN_TRANSACTION_TIMEOUT_MS}"
    )
}

/// Statements that take the advisory lock `key` in a transaction the caller already opened.
pub(crate) fn lock_prelude(schema: &SchemaName, key: &str) -> String {
    format!(
        "{};\nSELECT pg_advisory_xact_lock({})",
        session_limits(),
        advisory_lock_key(schema, Some(key))
    )
}

/// Tries to take the advisory lock `key` without waiting. Returns whether it got it.
pub(crate) fn try_lock(schema: &SchemaName, key: &str) -> String {
    format!(
        "SELECT pg_try_advisory_xact_lock({})",
        advisory_lock_key(schema, Some(key))
    )
}

pub(crate) fn transaction<I>(statements: I) -> String
where
    I: IntoIterator<Item = String>,
{
    let body = statements
        .into_iter()
        .filter(|statement| !statement.trim().is_empty())
        .collect::<Vec<_>>()
        .join(";\n");
    format!(
        "BEGIN;\nSET LOCAL lock_timeout = {LOCK_TIMEOUT_MS};\nSET LOCAL idle_in_transaction_session_timeout = {IDLE_IN_TRANSACTION_TIMEOUT_MS};\n{body};\nCOMMIT;"
    )
}

pub(crate) fn dollar_quoted(command: &str) -> String {
    format!("$cmd${command}$cmd$")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema() -> SchemaName {
        SchemaName::default()
    }

    #[test]
    fn literal_escapes_quotes_and_backslashes() {
        assert_eq!(literal("it's"), "E'it''s'");
        assert_eq!(literal(r"a\b"), r"E'a\\b'");
    }

    #[test]
    fn advisory_lock_key_hashes_schema_and_key() {
        let key = advisory_lock_key(&schema(), Some("create-queue"));
        assert!(key.contains("'.pgboss.pgbosscreate-queue'"));
    }

    #[test]
    fn advisory_lock_key_hashes_the_configured_text_like_pg_boss() {
        let bare = SchemaName::try_from("MySchema").unwrap();
        let quoted = SchemaName::try_from("\"My Schema\"").unwrap();
        assert!(advisory_lock_key(&bare, None).contains("'.pgboss.MySchema'"));
        assert!(advisory_lock_key(&quoted, None).contains("'.pgboss.\"My Schema\"'"));
    }

    #[test]
    fn locked_wraps_statements_in_a_transaction_after_the_lock() {
        let sql = locked(
            &schema(),
            ["SELECT 1".to_string(), String::new()],
            None,
        );
        assert!(sql.starts_with("BEGIN;"));
        assert!(sql.contains("pg_advisory_xact_lock"));
        assert!(sql.ends_with("SELECT 1;\nCOMMIT;"));
    }
}

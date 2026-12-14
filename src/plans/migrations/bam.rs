//! SQL for the BAM runner and for reading the `bam` table.

use std::ops::RangeInclusive;

use crate::plans::sql::literal;

use crate::domain::{BAM_LIVENESS_GRACE_SECONDS, BamStatus, SchemaName};

const BAM_COLUMNS: &str = "id, name, version, status, queue, table_name, command, error, created_on, started_on, completed_on";

/// Takes this interval's turn to run BAM commands. Returns a row only for the instance that got it.
pub(crate) fn try_set_bam_time(schema: &SchemaName, interval_seconds: u64) -> String {
    format!(
        "UPDATE {schema}.version
    SET bam_on = {schema}.job_now()
    WHERE EXTRACT( EPOCH FROM ({schema}.job_now() - COALESCE(bam_on, {schema}.job_now() - interval '1 week') ) ) >= {interval_seconds}
    RETURNING bam_on"
    )
}

/// Whether the in-progress row `alias` was abandoned: started long enough ago, and no build holds the
/// lock a concurrent index build takes on its table.
fn abandoned(schema: &SchemaName, alias: &str) -> String {
    let namespace = literal(schema.resolved());
    format!(
        "{alias}.started_on < {schema}.job_now() - interval '{BAM_LIVENESS_GRACE_SECONDS} seconds'
    AND NOT EXISTS (
      SELECT 1 FROM pg_locks l
      WHERE l.locktype = 'relation'
        AND l.granted
        AND l.mode = 'ShareUpdateExclusiveLock'
        AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
        AND l.relation = to_regclass(quote_ident({namespace}) || '.' || quote_ident({alias}.table_name))
    )"
    )
}

/// Claims the next command to run, for a transaction holding the claim lock. One command runs at a
/// time, in the order they were enqueued, and a command waits for the earlier ones of its version
/// and table. Failed and abandoned commands are attempted again unless `pending_only`.
///
/// Returns the claimed row, then whether it was attempted before, and its prior status and start.
pub(crate) fn claim_next(
    schema: &SchemaName,
    pending_only: bool,
    versions: RangeInclusive<i32>,
) -> String {
    let pending = BamStatus::Pending;
    let in_progress = BamStatus::InProgress;
    let completed = BamStatus::Completed;
    let claimable = if pending_only {
        format!("c.status = '{pending}'")
    } else {
        format!(
            "(c.status IN ('{pending}', '{failed}') OR (c.status = '{in_progress}' AND ({abandoned})))",
            failed = BamStatus::Failed,
            abandoned = abandoned(schema, "c")
        )
    };
    format!(
        "WITH candidate AS (
      SELECT c.id, c.status AS prior_status, c.started_on AS prior_started_on
      FROM {schema}.bam c
      WHERE {claimable}
        AND c.version BETWEEN {min} AND {max}
        AND NOT EXISTS (
          SELECT 1 FROM {schema}.bam p
          WHERE p.version = c.version
            AND p.table_name = c.table_name
            AND p.created_on < c.created_on
            AND p.status <> '{completed}'
        )
        AND NOT EXISTS (
          SELECT 1 FROM {schema}.bam g
          WHERE g.status = '{in_progress}' AND NOT ({running_abandoned})
        )
      ORDER BY (c.status != '{pending}'), c.created_on
      LIMIT 1
      FOR UPDATE OF c SKIP LOCKED
    )
    UPDATE {schema}.bam b
    SET status = '{in_progress}', started_on = {schema}.job_now()
    FROM candidate
    WHERE b.id = candidate.id
      AND b.status = candidate.prior_status
      AND b.started_on IS NOT DISTINCT FROM candidate.prior_started_on
    RETURNING b.id, b.name, b.version, b.status, b.queue, b.table_name, b.command, b.error,
      b.created_on, b.started_on, b.completed_on,
      candidate.prior_status <> '{pending}' AS reattempt,
      candidate.prior_status, candidate.prior_started_on",
        min = versions.start(),
        max = versions.end(),
        running_abandoned = abandoned(schema, "g"),
    )
}

/// Gives a claimed command back as it was. Binds the id, the prior status and start, and the start
/// the claim stamped, so a command claimed again since is left alone.
pub(crate) fn release(schema: &SchemaName) -> String {
    format!(
        "UPDATE {schema}.bam
    SET status = $2, started_on = $3
    WHERE id = $1
      AND status = '{in_progress}'
      AND started_on = $4",
        in_progress = BamStatus::InProgress
    )
}

/// Binds the id.
pub(crate) fn set_completed(schema: &SchemaName) -> String {
    format!(
        "UPDATE {schema}.bam
    SET status = '{completed}', completed_on = {schema}.job_now(), error = NULL
    WHERE id = $1",
        completed = BamStatus::Completed
    )
}

/// Binds the id and the error.
pub(crate) fn set_failed(schema: &SchemaName) -> String {
    format!(
        "UPDATE {schema}.bam
    SET status = '{failed}', error = $2, completed_on = {schema}.job_now()
    WHERE id = $1",
        failed = BamStatus::Failed
    )
}

/// Marks a command that matches no migration as rejected, recording a fingerprint of it rather than
/// the SQL itself. Binds the id; returns the recorded error.
pub(crate) fn set_rejected(schema: &SchemaName) -> String {
    format!(
        "UPDATE {schema}.bam
    SET status = '{rejected}',
      error = format(
        'bam command %s (%s, version %s, table %s) does not match a pg-boss migration and was not run (command sha256 %s, %s bytes)',
        id, name, version, table_name, encode(sha256(convert_to(command, 'UTF8')), 'hex'), octet_length(command)
      ),
      completed_on = {schema}.job_now()
    WHERE id = $1
    RETURNING error, encode(sha256(convert_to(command, 'UTF8')), 'hex') AS command_sha256",
        rejected = BamStatus::Rejected
    )
}

/// Whether the index named by `$1` is invalid; no row when it does not exist.
pub(crate) fn index_invalid(schema: &SchemaName) -> String {
    let namespace = literal(schema.resolved());
    format!(
        "SELECT NOT i.indisvalid AS invalid
    FROM pg_class c
    JOIN pg_index i ON i.indexrelid = c.oid
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = {namespace} AND c.relname = $1"
    )
}

/// Drops an invalid index a failed concurrent build left behind, so the build can run again.
pub(crate) fn drop_index(schema: &SchemaName, index: &str) -> String {
    format!("DROP INDEX CONCURRENTLY IF EXISTS {schema}.{index}")
}

/// A comment that names the row a command runs for, so it can be found in `pg_stat_activity`.
pub(crate) fn tagged(id: &crate::domain::BamId, command: &str) -> String {
    format!("{}\n{command}", command_tag(id))
}

/// The comment that marks the statement run for BAM row `id`.
fn command_tag(id: &crate::domain::BamId) -> String {
    format!("/* pgboss bam {id} */")
}

/// Cancels the backend running the statement tagged for BAM row $1. `state = 'active'` skips a
/// pooled connection that went idle with the tagged statement as its last query.
pub(crate) fn cancel_command() -> String {
    "SELECT COALESCE(bool_or(pg_cancel_backend(pid)), false)
    FROM pg_stat_activity
    WHERE datname = current_database()
      AND pid <> pg_backend_pid()
      AND state = 'active'
      AND query LIKE '/* pgboss bam ' || $1::text || ' */%'"
        .to_string()
}

pub(crate) fn status_summary(schema: &SchemaName) -> String {
    format!(
        "SELECT status, count(*)::int, max(created_on)
    FROM {schema}.bam
    GROUP BY status
    ORDER BY status"
    )
}

/// Binds the limit, or with `after` the id of the previous page's last row and then the limit.
pub(crate) fn entries(schema: &SchemaName, after: bool) -> String {
    let (page, limit) = if after {
        (
            format!(
                "WHERE (version, created_on, id) > (
      (SELECT version FROM {schema}.bam WHERE id = $1),
      (SELECT created_on FROM {schema}.bam WHERE id = $1),
      $1
    )"
            ),
            "$2",
        )
    } else {
        (String::new(), "$1")
    };
    format!(
        "SELECT {BAM_COLUMNS}
    FROM {schema}.bam
    {page}
    ORDER BY version, created_on, id
    LIMIT {limit}"
    )
}

/// Binds the id.
pub(crate) fn entry_exists(schema: &SchemaName) -> String {
    format!("SELECT EXISTS (SELECT 1 FROM {schema}.bam WHERE id = $1)")
}

/// The index a `CREATE [UNIQUE] INDEX CONCURRENTLY [IF NOT EXISTS] name` command builds.
pub(crate) fn concurrent_index_name(command: &str) -> Option<&str> {
    let mut words = command.split_whitespace();
    let keyword = |expected: &str, word: Option<&str>| {
        word.is_some_and(|word| word.eq_ignore_ascii_case(expected))
    };
    if !keyword("CREATE", words.next()) {
        return None;
    }
    let mut word = words.next();
    if keyword("UNIQUE", word) {
        word = words.next();
    }
    if !keyword("INDEX", word) || !keyword("CONCURRENTLY", words.next()) {
        return None;
    }
    let mut name = words.next();
    if keyword("IF", name) {
        let not_exists = keyword("NOT", words.next()) && keyword("EXISTS", words.next());
        name = not_exists.then(|| words.next()).flatten();
    }
    name.map(|name| name.trim_matches('"'))
        .filter(|name| !name.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrent_index_name_reads_every_spelling() {
        assert_eq!(
            concurrent_index_name(
                "\n  CREATE INDEX CONCURRENTLY IF NOT EXISTS job_common_i7 ON s.job_common (name)"
            ),
            Some("job_common_i7")
        );
        assert_eq!(
            concurrent_index_name("create unique index concurrently \"i13\" on s.t (a)"),
            Some("i13")
        );
        assert_eq!(
            concurrent_index_name("DROP INDEX CONCURRENTLY IF EXISTS s.i5"),
            None
        );
        assert_eq!(
            concurrent_index_name("CREATE INDEX i1 ON s.t (a)"),
            None
        );
    }

    #[test]
    fn pending_only_claims_skip_failed_and_abandoned_commands() {
        let schema = SchemaName::default();
        let every = claim_next(&schema, false, 26..=49);
        let pending = claim_next(&schema, true, 26..=49);
        assert!(every.contains("c.status IN ('pending', 'failed')"));
        assert!(pending.contains("WHERE c.status = 'pending'"));
        assert!(pending.contains("c.version BETWEEN 26 AND 49"));
    }

    #[test]
    fn entries_page_after_a_row() {
        let schema = SchemaName::default();
        assert!(entries(&schema, false).ends_with("LIMIT $1"));
        assert!(entries(&schema, true).contains("(version, created_on, id) >"));
        assert!(entries(&schema, true).ends_with("LIMIT $2"));
    }
}

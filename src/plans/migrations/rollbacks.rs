//! What undoing each schema version from 26 on takes: the DDL that returns the schema to the shape
//! of the version before it. Like the migrations, each step is history and never changes.

use super::history;
use crate::{
    domain::SchemaName,
    plans::{job_table::KEY_STRICT_FIFO_CHECK, sql::dollar_quoted},
};

/// Runs `command`, written for the base job table, on `job_common` and every partition.
fn on_every_job_table(schema: &SchemaName, command: &str) -> String {
    format!(
        "SELECT {schema}.job_table_run({})",
        dollar_quoted(command)
    )
}

fn drop_job_index(schema: &SchemaName, index: &str) -> String {
    on_every_job_table(
        schema,
        &format!("DROP INDEX IF EXISTS {schema}.{index}"),
    )
}

fn drop_column(schema: &SchemaName, table: &str, column: &str) -> String {
    format!("ALTER TABLE {schema}.{table} DROP COLUMN {column}")
}

fn drop_columns(schema: &SchemaName, table: &str, columns: &[&str]) -> String {
    let drops = columns
        .iter()
        .map(|column| format!("DROP COLUMN {column}"))
        .collect::<Vec<_>>()
        .join(", ");
    format!("ALTER TABLE {schema}.{table} {drops}")
}

pub(super) fn v26(schema: &SchemaName) -> Vec<String> {
    vec![format!("DROP INDEX {schema}.job_i6")]
}

pub(super) fn v27(schema: &SchemaName) -> Vec<String> {
    let renames = (1..=6)
        .rev()
        .map(|n| format!("ALTER INDEX {schema}.job_common_i{n} RENAME TO job_i{n}"));
    renames
        .chain([
            drop_job_index(schema, "job_i7"),
            history::create_queue(schema, 26),
            format!("DROP FUNCTION {schema}.job_table_run(text, text, text)"),
            format!("DROP FUNCTION {schema}.job_table_run_async(text, int, text, text, text)"),
            format!("DROP FUNCTION {schema}.job_table_format(text, text)"),
            format!("DROP TABLE {schema}.bam"),
            drop_column(schema, "version", "bam_on"),
            drop_column(schema, "job", "group_tier"),
            drop_column(schema, "job", "group_id"),
        ])
        .collect()
}

pub(super) fn v28(schema: &SchemaName) -> Vec<String> {
    vec![
        drop_job_index(schema, "job_i8"),
        on_every_job_table(
            schema,
            &format!("ALTER TABLE {schema}.job DROP CONSTRAINT IF EXISTS {KEY_STRICT_FIFO_CHECK}"),
        ),
        history::create_queue(schema, 27),
    ]
}

pub(super) fn v29(schema: &SchemaName) -> Vec<String> {
    vec![
        format!("DROP INDEX {schema}.warning_i1"),
        format!("DROP TABLE {schema}.warning"),
    ]
}

pub(super) fn v30(schema: &SchemaName) -> Vec<String> {
    vec![
        history::create_queue(schema, 28),
        drop_column(schema, "queue", "heartbeat_seconds"),
        drop_column(schema, "job", "heartbeat_seconds"),
        drop_column(schema, "job", "heartbeat_on"),
    ]
}

pub(super) fn v31(schema: &SchemaName) -> Vec<String> {
    vec![
        format!("DROP INDEX IF EXISTS {schema}.job_dep_parent_idx"),
        format!("DROP TABLE IF EXISTS {schema}.job_dependency"),
        history::create_queue(schema, 30),
        drop_job_index(schema, "job_i5"),
        on_every_job_table(
            schema,
            &format!(
                "CREATE INDEX job_i5 ON {schema}.job (name, start_after) INCLUDE (priority, created_on, id) WHERE state < 'active'"
            ),
        ),
        drop_column(schema, "job", "pending_dependencies"),
        drop_column(schema, "job", "blocking"),
        drop_column(schema, "job", "blocked"),
    ]
}

pub(super) fn v32(schema: &SchemaName) -> Vec<String> {
    vec![
        drop_column(schema, "queue", "ready_count"),
        drop_column(schema, "queue", "failed_count"),
        history::create_queue(schema, 31),
        drop_column(schema, "queue", "notify"),
    ]
}

pub(super) fn v33(schema: &SchemaName) -> Vec<String> {
    vec![
        history::create_queue(schema, 32),
        drop_job_index(schema, "job_i5"),
        on_every_job_table(
            schema,
            &format!(
                "CREATE INDEX job_i5 ON {schema}.job (name, start_after) INCLUDE (priority, created_on, id) WHERE state < 'active' AND NOT blocked"
            ),
        ),
        drop_job_index(schema, "job_i9"),
        drop_column(schema, "version", "flow_on"),
    ]
}

pub(super) fn v34(schema: &SchemaName) -> Vec<String> {
    [
        "source_name",
        "source_id",
        "source_created_on",
        "source_retry_count",
    ]
    .into_iter()
    .map(|column| drop_column(schema, "job", column))
    .collect()
}

pub(super) fn v35(schema: &SchemaName) -> Vec<String> {
    vec![
        drop_column(schema, "queue", "ready_history"),
        format!("DROP TABLE IF EXISTS {schema}.queue_stats"),
    ]
}

pub(super) fn nothing(_: &SchemaName) -> Vec<String> {
    vec![]
}

pub(super) fn v37(schema: &SchemaName) -> Vec<String> {
    vec![history::job_table_format_v36(schema)]
}

pub(super) fn v38(schema: &SchemaName) -> Vec<String> {
    vec![
        history::create_queue(schema, 33),
        drop_job_index(schema, "job_i10"),
    ]
}

pub(super) fn v39(schema: &SchemaName) -> Vec<String> {
    vec![drop_column(schema, "version", "reindex_on")]
}

pub(super) fn v40(schema: &SchemaName) -> Vec<String> {
    vec![
        history::create_queue(schema, 38),
        on_every_job_table(
            schema,
            &format!(
                "CREATE INDEX IF NOT EXISTS job_i5 ON {schema}.job (name, start_after) WHERE state < 'active' AND NOT blocked"
            ),
        ),
        drop_job_index(schema, "job_i11"),
        drop_column(schema, "queue", "monitor_claim_on"),
        drop_column(schema, "version", "monitor_backoff_on"),
    ]
}

pub(super) fn v41(schema: &SchemaName) -> Vec<String> {
    vec![
        drop_column(schema, "schedule", "kind"),
        drop_column(schema, "schedule", "last_job_id"),
    ]
}

pub(super) fn v42(schema: &SchemaName) -> Vec<String> {
    vec![
        history::create_queue(schema, 40),
        format!("DROP FUNCTION {schema}.job_now()"),
    ]
}

pub(super) fn v43(schema: &SchemaName) -> Vec<String> {
    vec![
        history::create_queue(schema, 42),
        drop_job_index(schema, "job_i12"),
        drop_columns(
            schema,
            "queue",
            &[
                "created_delta",
                "completed_delta",
                "failed_delta",
                "delta_on",
                "delta_seconds",
            ],
        ),
        drop_columns(
            schema,
            "queue_stats",
            &[
                "created_delta",
                "completed_delta",
                "failed_delta",
                "delta_seconds",
                "delta_on",
            ],
        ),
        drop_columns(
            schema,
            "job",
            &["source_output", "source_root_id"],
        ),
    ]
}

pub(super) fn v44(schema: &SchemaName) -> Vec<String> {
    vec![
        format!("DROP TABLE {schema}.instance"),
        drop_columns(
            schema,
            "queue",
            &[
                "blocked_count",
                "wait_bins",
                "run_bins",
                "ready_oldest_seconds",
            ],
        ),
        drop_columns(
            schema,
            "queue_stats",
            &["wait_bins", "run_bins", "ready_oldest_seconds"],
        ),
        drop_column(schema, "job", "trace_context"),
    ]
}

pub(super) fn v45(schema: &SchemaName) -> Vec<String> {
    vec![
        history::create_queue(schema, 43),
        drop_job_index(schema, "job_i13"),
        drop_column(schema, "job", "upsert_by_key"),
    ]
}

pub(super) fn v46(schema: &SchemaName) -> Vec<String> {
    std::iter::once(history::create_queue(schema, 45))
        .chain(
            ["job_i17", "job_i16", "job_i15", "job_i14"]
                .into_iter()
                .map(|index| drop_job_index(schema, index)),
        )
        .chain([drop_columns(
            schema,
            "queue",
            &["retained_on", "retained_count"],
        )])
        .collect()
}

pub(super) fn v47(schema: &SchemaName) -> Vec<String> {
    vec![drop_column(schema, "schedule", "sent_on")]
}

pub(super) fn v48(schema: &SchemaName) -> Vec<String> {
    vec![drop_column(schema, "queue", "paused_on")]
}

pub(super) fn v49(schema: &SchemaName) -> Vec<String> {
    vec![
        history::create_queue(schema, 46),
        drop_job_index(schema, "job_i18"),
    ]
}

//! What each schema version from 26 on adds. A migration is history: once released it never changes,
//! so each step keeps the DDL of its own version, even where a later version reshapes the object.

use super::{AsyncCommand, AsyncTarget, Migration, rollbacks, snapshots};
use crate::plans::sql::literal;
use crate::{
    domain::{QueuePolicy, SchemaName},
    plans::{
        install::clock_function,
        job_table::{COMMON_JOB_TABLE, KEY_STRICT_FIFO_CHECK},
        sql::dollar_quoted,
    },
};

/// Index numbers of the `job_common` indexes that version 27 renames from `job_iN`.
const RENAMED_COMMON_INDEXES: std::ops::RangeInclusive<u8> = 1..=7;

pub(super) static MIGRATIONS: [Migration; 24] = [
    Migration {
        version: 26,
        install: v26,
        uninstall: rollbacks::v26,
        redefines_create_queue: true,
        async_commands: &[],
    },
    Migration {
        version: 27,
        install: v27,
        uninstall: rollbacks::v27,
        redefines_create_queue: true,
        async_commands: &V27_ASYNC,
    },
    Migration {
        version: 28,
        install: v28,
        uninstall: rollbacks::v28,
        redefines_create_queue: true,
        async_commands: &V28_ASYNC,
    },
    Migration {
        version: 29,
        install: v29,
        uninstall: rollbacks::v29,
        redefines_create_queue: false,
        async_commands: &[],
    },
    Migration {
        version: 30,
        install: v30,
        uninstall: rollbacks::v30,
        redefines_create_queue: true,
        async_commands: &[],
    },
    Migration {
        version: 31,
        install: v31,
        uninstall: rollbacks::v31,
        redefines_create_queue: true,
        async_commands: &[],
    },
    Migration {
        version: 32,
        install: v32,
        uninstall: rollbacks::v32,
        redefines_create_queue: true,
        async_commands: &[],
    },
    Migration {
        version: 33,
        install: v33,
        uninstall: rollbacks::v33,
        redefines_create_queue: true,
        async_commands: &V33_ASYNC,
    },
    Migration {
        version: 34,
        install: v34,
        uninstall: rollbacks::v34,
        redefines_create_queue: false,
        async_commands: &[],
    },
    Migration {
        version: 35,
        install: v35,
        uninstall: rollbacks::v35,
        redefines_create_queue: false,
        async_commands: &[],
    },
    Migration {
        version: 36,
        install: v36,
        uninstall: rollbacks::nothing,
        redefines_create_queue: false,
        async_commands: &[],
    },
    Migration {
        version: 37,
        install: v37,
        uninstall: rollbacks::v37,
        redefines_create_queue: false,
        async_commands: &[],
    },
    Migration {
        version: 38,
        install: no_ddl,
        uninstall: rollbacks::v38,
        redefines_create_queue: true,
        async_commands: &V38_ASYNC,
    },
    Migration {
        version: 39,
        install: v39,
        uninstall: rollbacks::v39,
        redefines_create_queue: false,
        async_commands: &[],
    },
    Migration {
        version: 40,
        install: v40,
        uninstall: rollbacks::v40,
        redefines_create_queue: true,
        async_commands: &V40_ASYNC,
    },
    Migration {
        version: 41,
        install: v41,
        uninstall: rollbacks::v41,
        redefines_create_queue: false,
        async_commands: &[],
    },
    Migration {
        version: 42,
        install: v42,
        uninstall: rollbacks::v42,
        redefines_create_queue: true,
        async_commands: &[],
    },
    Migration {
        version: 43,
        install: v43,
        uninstall: rollbacks::v43,
        redefines_create_queue: true,
        async_commands: &V43_ASYNC,
    },
    Migration {
        version: 44,
        install: v44,
        uninstall: rollbacks::v44,
        redefines_create_queue: false,
        async_commands: &[],
    },
    Migration {
        version: 45,
        install: v45,
        uninstall: rollbacks::v45,
        redefines_create_queue: true,
        async_commands: &V45_ASYNC,
    },
    Migration {
        version: 46,
        install: v46,
        uninstall: rollbacks::v46,
        redefines_create_queue: true,
        async_commands: &V46_ASYNC,
    },
    Migration {
        version: 47,
        install: v47,
        uninstall: rollbacks::v47,
        redefines_create_queue: false,
        async_commands: &[],
    },
    Migration {
        version: 48,
        install: v48,
        uninstall: rollbacks::v48,
        redefines_create_queue: false,
        async_commands: &[],
    },
    Migration {
        version: 49,
        install: no_ddl,
        uninstall: rollbacks::v49,
        redefines_create_queue: true,
        async_commands: &V49_ASYNC,
    },
];

fn no_ddl(_: &SchemaName) -> Vec<String> {
    Vec::new()
}

fn v26(schema: &SchemaName) -> Vec<String> {
    vec![format!(
        "CREATE UNIQUE INDEX job_i6 ON {schema}.{COMMON_JOB_TABLE} (name, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'exclusive'"
    )]
}

fn v27(schema: &SchemaName) -> Vec<String> {
    let renames = RENAMED_COMMON_INDEXES.map(|index| {
        format!("ALTER INDEX IF EXISTS {schema}.job_i{index} RENAME TO {COMMON_JOB_TABLE}_i{index}")
    });
    [
        format!(
            "ALTER TABLE {schema}.version ADD COLUMN IF NOT EXISTS bam_on timestamp with time zone"
        ),
        format!(
            "CREATE TABLE IF NOT EXISTS {schema}.bam (
      id uuid PRIMARY KEY default gen_random_uuid(),
      name text NOT NULL,
      version int NOT NULL,
      status text NOT NULL DEFAULT 'pending',
      queue text,
      table_name text NOT NULL,
      command text NOT NULL,
      error text,
      created_on timestamp with time zone NOT NULL DEFAULT now(),
      started_on timestamp with time zone,
      completed_on timestamp with time zone
    )"
        ),
        snapshots::or_replace(snapshots::job_table_format(schema)),
        snapshots::or_replace(snapshots::job_table_run_async(schema)),
        snapshots::or_replace(snapshots::job_table_run(schema)),
        format!("ALTER TABLE {schema}.job ADD COLUMN IF NOT EXISTS group_id text"),
        format!("ALTER TABLE {schema}.job ADD COLUMN IF NOT EXISTS group_tier text"),
    ]
    .into_iter()
    .chain(renames)
    .collect()
}

static V27_ASYNC: [AsyncCommand; 1] = [AsyncCommand {
    // The misspelling is pg-boss's: the name is part of the stored command.
    name: "group_concurency_index",
    target: AsyncTarget::AllJobTables,
    legacy: true,
    command: |schema| {
        format!(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS job_i7 ON {schema}.job (name, group_id) WHERE state = 'active' AND group_id IS NOT NULL"
        )
    },
}];

fn v28(schema: &SchemaName) -> Vec<String> {
    let check = format!(
        "ALTER TABLE {schema}.job ADD CONSTRAINT {KEY_STRICT_FIFO_CHECK} CHECK (NOT (policy = 'key_strict_fifo' AND singleton_key IS NULL))"
    );
    vec![format!(
        "SELECT {schema}.job_table_run({}, '{COMMON_JOB_TABLE}')",
        dollar_quoted(&check)
    )]
}

static V28_ASYNC: [AsyncCommand; 1] = [AsyncCommand {
    name: "key_strict_fifo_index",
    target: AsyncTarget::CommonTable,
    legacy: true,
    command: |schema| {
        format!(
            "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS job_i8 ON {schema}.job (name, singleton_key) WHERE state IN ('active', 'retry', 'failed') AND policy = 'key_strict_fifo'"
        )
    },
}];

fn v29(schema: &SchemaName) -> Vec<String> {
    vec![
        format!(
            "CREATE TABLE {schema}.warning (
      id uuid PRIMARY KEY default gen_random_uuid(),
      type text NOT NULL,
      message text NOT NULL,
      data jsonb,
      created_on timestamp with time zone NOT NULL DEFAULT now()
    )"
        ),
        format!("CREATE INDEX warning_i1 ON {schema}.warning (created_on DESC)"),
    ]
}

fn v30(schema: &SchemaName) -> Vec<String> {
    vec![
        format!("ALTER TABLE {schema}.job ADD COLUMN heartbeat_on timestamp with time zone"),
        format!("ALTER TABLE {schema}.job ADD COLUMN heartbeat_seconds int"),
        format!("ALTER TABLE {schema}.queue ADD COLUMN heartbeat_seconds int"),
    ]
}

fn v31(schema: &SchemaName) -> Vec<String> {
    vec![
        format!("ALTER TABLE {schema}.job ADD COLUMN blocked boolean NOT NULL DEFAULT false"),
        format!("ALTER TABLE {schema}.job ADD COLUMN blocking boolean NOT NULL DEFAULT false"),
        format!("ALTER TABLE {schema}.job ADD COLUMN pending_dependencies int NOT NULL DEFAULT 0"),
        format!(
            "CREATE TABLE IF NOT EXISTS {schema}.job_dependency (
      child_name text NOT NULL,
      child_id uuid NOT NULL,
      parent_name text NOT NULL,
      parent_id uuid NOT NULL,
      PRIMARY KEY (child_name, child_id, parent_name, parent_id)
    )"
        ),
        format!(
            "CREATE INDEX IF NOT EXISTS job_dep_parent_idx ON {schema}.job_dependency (parent_name, parent_id)"
        ),
    ]
}

fn v32(schema: &SchemaName) -> Vec<String> {
    vec![
        format!("ALTER TABLE {schema}.queue ADD COLUMN notify boolean NOT NULL DEFAULT false"),
        format!("ALTER TABLE {schema}.queue ADD COLUMN failed_count int NOT NULL DEFAULT 0"),
        format!("ALTER TABLE {schema}.queue ADD COLUMN ready_count int NOT NULL DEFAULT 0"),
    ]
}

fn v33(schema: &SchemaName) -> Vec<String> {
    vec![
        format!(
            "ALTER TABLE {schema}.version ADD COLUMN IF NOT EXISTS flow_on timestamp with time zone"
        ),
        bam_created_on_default(schema),
    ]
}

static V33_ASYNC: [AsyncCommand; 3] = [
    AsyncCommand {
        name: "flow_resolver_index",
        target: AsyncTarget::AllJobTables,
        legacy: true,
        command: |schema| {
            format!(
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS job_i9 ON {schema}.job (name, id) WHERE blocking AND state = 'completed'"
            )
        },
    },
    AsyncCommand {
        name: "fetch_index_drop",
        target: AsyncTarget::AllJobTables,
        legacy: true,
        command: |schema| format!("DROP INDEX CONCURRENTLY IF EXISTS {schema}.job_i5"),
    },
    AsyncCommand {
        name: "fetch_index",
        target: AsyncTarget::AllJobTables,
        legacy: true,
        command: |schema| {
            format!(
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS job_i5 ON {schema}.job (name, start_after) WHERE state < 'active' AND NOT blocked"
            )
        },
    },
];

fn v34(schema: &SchemaName) -> Vec<String> {
    [
        ("source_name", "text"),
        ("source_id", "uuid"),
        (
            "source_created_on",
            "timestamp with time zone",
        ),
        ("source_retry_count", "int"),
    ]
    .into_iter()
    .map(|(column, kind)| {
        format!("ALTER TABLE {schema}.job ADD COLUMN IF NOT EXISTS {column} {kind}")
    })
    .collect()
}

fn v35(schema: &SchemaName) -> Vec<String> {
    let namespace = literal(schema.resolved());
    vec![
        format!(
            "CREATE TABLE {schema}.queue_stats (
      id uuid NOT NULL DEFAULT gen_random_uuid(),
      name text NOT NULL,
      deferred_count int NOT NULL DEFAULT 0,
      queued_count   int NOT NULL DEFAULT 0,
      ready_count    int NOT NULL DEFAULT 0,
      active_count   int NOT NULL DEFAULT 0,
      failed_count   int NOT NULL DEFAULT 0,
      total_count    int NOT NULL DEFAULT 0,
      captured_on timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (id, captured_on)
    ) PARTITION BY RANGE (captured_on)"
        ),
        format!(
            "CREATE INDEX queue_stats_i1 ON {schema}.queue_stats (name, captured_on DESC) INCLUDE (deferred_count, queued_count, ready_count, active_count, failed_count, total_count)"
        ),
        // Version 35 predates job_now(), so it dates today's and tomorrow's partitions by now().
        format!(
            "DO $$
    DECLARE
      d date;
      i int;
      part_name text;
    BEGIN
      FOR i IN 0..1 LOOP
        d := (now() AT TIME ZONE 'UTC')::date + i;
        part_name := 'queue_stats_' || to_char(d, 'YYYYMMDD');
        IF NOT EXISTS (
          SELECT 1 FROM pg_class c
          JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE n.nspname = {namespace} AND c.relname = part_name
        ) THEN
          EXECUTE format(
            'CREATE TABLE {schema}.%I PARTITION OF {schema}.queue_stats FOR VALUES FROM (%L) TO (%L)',
            part_name,
            to_char(d, 'YYYY-MM-DD') || ' 00:00:00+00',
            to_char(d + 1, 'YYYY-MM-DD') || ' 00:00:00+00'
          );
        END IF;
      END LOOP;
    END;
    $$"
        ),
        format!("ALTER TABLE {schema}.queue ADD COLUMN ready_history int[] NOT NULL DEFAULT '{{}}'"),
    ]
}

/// Version 36 repeats version 33's change for schemas that reached 33 before 33 carried it.
fn v36(schema: &SchemaName) -> Vec<String> {
    vec![bam_created_on_default(schema)]
}

fn bam_created_on_default(schema: &SchemaName) -> String {
    format!("ALTER TABLE {schema}.bam ALTER COLUMN created_on SET DEFAULT clock_timestamp()")
}

fn v37(schema: &SchemaName) -> Vec<String> {
    vec![snapshots::or_replace(snapshots::job_table_format(schema))]
}

static V38_ASYNC: [AsyncCommand; 1] = [AsyncCommand {
    name: "key_strict_fifo_head_index",
    target: AsyncTarget::Policy(QueuePolicy::KeyStrictFifo),
    legacy: false,
    command: |schema| {
        format!(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS job_i10 ON {schema}.job (name, singleton_key, state DESC, created_on, id) INCLUDE (start_after) WHERE state < 'active' AND NOT blocked AND policy = 'key_strict_fifo'"
        )
    },
}];

fn v39(schema: &SchemaName) -> Vec<String> {
    vec![format!(
        "ALTER TABLE {schema}.version ADD COLUMN IF NOT EXISTS reindex_on timestamp with time zone"
    )]
}

fn v40(schema: &SchemaName) -> Vec<String> {
    vec![
        format!(
            "ALTER TABLE {schema}.version ADD COLUMN IF NOT EXISTS monitor_backoff_on timestamp with time zone"
        ),
        format!(
            "ALTER TABLE {schema}.queue ADD COLUMN IF NOT EXISTS monitor_claim_on timestamp with time zone"
        ),
        format!(
            "UPDATE {schema}.queue SET monitor_claim_on = monitor_on WHERE monitor_claim_on IS NULL"
        ),
    ]
}

static V40_ASYNC: [AsyncCommand; 2] = [
    AsyncCommand {
        name: "fetch_index_priority_build",
        target: AsyncTarget::AllJobTables,
        legacy: false,
        command: |schema| {
            format!(
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS job_i11 ON {schema}.job (name, priority DESC, created_on, start_after) WHERE state < 'active' AND NOT blocked"
            )
        },
    },
    AsyncCommand {
        name: "fetch_index_retire",
        target: AsyncTarget::AllJobTables,
        legacy: false,
        command: |schema| format!("DROP INDEX CONCURRENTLY IF EXISTS {schema}.job_i5"),
    },
];

fn v41(schema: &SchemaName) -> Vec<String> {
    vec![
        format!(
            "ALTER TABLE {schema}.schedule ADD COLUMN IF NOT EXISTS kind text NOT NULL DEFAULT 'cron' CHECK (kind IN ('cron', 'rrule'))"
        ),
        // Schedules stored before kinds existed are recurrence rules when their text says so.
        format!(
            "UPDATE {schema}.schedule SET kind = 'rrule'
      WHERE kind = 'cron'
        AND (cron ~* '(^|[[:space:]]|;)FREQ=' OR cron ~* '(^|[[:space:]])(DTSTART|RRULE|RDATE|EXDATE)[;:]')"
        ),
        format!("UPDATE {schema}.schedule SET timezone = 'UTC' WHERE timezone IS NULL"),
        format!("ALTER TABLE {schema}.schedule ALTER COLUMN timezone SET DEFAULT 'UTC'"),
        format!("ALTER TABLE {schema}.schedule ADD COLUMN IF NOT EXISTS last_job_id uuid"),
    ]
}

fn v42(schema: &SchemaName) -> Vec<String> {
    vec![snapshots::or_replace(clock_function(schema))]
}

fn v43(schema: &SchemaName) -> Vec<String> {
    vec![
        format!(
            "ALTER TABLE {schema}.queue
      ADD COLUMN created_delta int NOT NULL DEFAULT 0,
      ADD COLUMN completed_delta int NOT NULL DEFAULT 0,
      ADD COLUMN failed_delta int NOT NULL DEFAULT 0,
      ADD COLUMN delta_on timestamp with time zone,
      ADD COLUMN delta_seconds int"
        ),
        format!(
            "ALTER TABLE {schema}.queue_stats
      ADD COLUMN created_delta int,
      ADD COLUMN completed_delta int,
      ADD COLUMN failed_delta int,
      ADD COLUMN delta_seconds int,
      ADD COLUMN delta_on timestamp with time zone"
        ),
        format!(
            "ALTER TABLE {schema}.job
      ADD COLUMN IF NOT EXISTS source_output jsonb,
      ADD COLUMN IF NOT EXISTS source_root_id uuid"
        ),
    ]
}

static V43_ASYNC: [AsyncCommand; 1] = [AsyncCommand {
    name: "source_root_index_build",
    target: AsyncTarget::AllJobTables,
    legacy: false,
    command: |schema| {
        format!(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS job_i12 ON {schema}.job (source_root_id) WHERE source_root_id IS NOT NULL"
        )
    },
}];

fn v44(schema: &SchemaName) -> Vec<String> {
    vec![
        format!(
            "CREATE TABLE {schema}.instance (
      id uuid PRIMARY KEY,
      name text,
      host text NOT NULL,
      pid int NOT NULL,
      version text NOT NULL,
      node_version text NOT NULL,
      application_name text,
      heartbeat_seconds int NOT NULL,
      supervise bool NOT NULL,
      schedule bool NOT NULL,
      migrate bool NOT NULL,
      persist_queue_stats bool NOT NULL,
      persist_warnings bool NOT NULL,
      pool_max int,
      pool_total int,
      pool_idle int,
      pool_waiting int,
      workers jsonb NOT NULL DEFAULT '[]'::jsonb,
      metrics jsonb,
      config jsonb NOT NULL DEFAULT '{{}}'::jsonb,
      crash_restarts int NOT NULL DEFAULT 0,
      crash_restarts_since timestamptz,
      started_on timestamptz NOT NULL DEFAULT now(),
      heartbeat_on timestamptz NOT NULL DEFAULT now(),
      stopped_on timestamptz
    )"
        ),
        format!(
            "ALTER TABLE {schema}.queue
      ADD COLUMN blocked_count int NOT NULL DEFAULT 0,
      ADD COLUMN wait_bins int[],
      ADD COLUMN run_bins int[],
      ADD COLUMN ready_oldest_seconds int"
        ),
        format!(
            "ALTER TABLE {schema}.queue_stats
      ADD COLUMN wait_bins int[],
      ADD COLUMN run_bins int[],
      ADD COLUMN ready_oldest_seconds int"
        ),
        format!("ALTER TABLE {schema}.job ADD COLUMN IF NOT EXISTS trace_context jsonb"),
    ]
}

fn v45(schema: &SchemaName) -> Vec<String> {
    vec![format!(
        "ALTER TABLE {schema}.job ADD COLUMN IF NOT EXISTS upsert_by_key bool"
    )]
}

static V45_ASYNC: [AsyncCommand; 1] = [AsyncCommand {
    name: "upsert_index_build",
    target: AsyncTarget::AllJobTables,
    legacy: false,
    command: |schema| {
        format!(
            "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS job_i13 ON {schema}.job (name, singleton_key) WHERE state = 'created' AND upsert_by_key"
        )
    },
}];

fn v46(schema: &SchemaName) -> Vec<String> {
    vec![format!(
        "ALTER TABLE {schema}.queue ADD COLUMN IF NOT EXISTS retained_count int, ADD COLUMN IF NOT EXISTS retained_on timestamp with time zone"
    )]
}

static V46_ASYNC: [AsyncCommand; 4] = [
    AsyncCommand {
        name: "live_index_build",
        target: AsyncTarget::AllJobTables,
        legacy: false,
        command: |schema| {
            format!(
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS job_i14 ON {schema}.job (name, state, blocked, start_after) WHERE state IN ('created', 'retry', 'active', 'failed')"
            )
        },
    },
    AsyncCommand {
        name: "created_index_build",
        target: AsyncTarget::AllJobTables,
        legacy: false,
        command: |schema| {
            format!(
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS job_i15 ON {schema}.job (name, created_on)"
            )
        },
    },
    AsyncCommand {
        name: "completed_index_build",
        target: AsyncTarget::AllJobTables,
        legacy: false,
        command: |schema| {
            format!(
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS job_i16 ON {schema}.job (name, completed_on) WHERE completed_on IS NOT NULL"
            )
        },
    },
    AsyncCommand {
        name: "queued_key_index_build",
        target: AsyncTarget::AllJobTables,
        legacy: false,
        command: |schema| {
            format!(
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS job_i17 ON {schema}.job (name, singleton_key, created_on) WHERE state < 'active' AND singleton_key IS NOT NULL"
            )
        },
    },
];

fn v47(schema: &SchemaName) -> Vec<String> {
    vec![format!(
        "ALTER TABLE {schema}.schedule ADD COLUMN IF NOT EXISTS sent_on timestamp with time zone"
    )]
}

fn v48(schema: &SchemaName) -> Vec<String> {
    vec![format!(
        "ALTER TABLE {schema}.queue ADD COLUMN IF NOT EXISTS paused_on timestamp with time zone"
    )]
}

static V49_ASYNC: [AsyncCommand; 1] = [AsyncCommand {
    name: "group_fetch_index_build",
    target: AsyncTarget::AllJobTables,
    legacy: false,
    command: |schema| {
        format!(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS job_i18 ON {schema}.job (name, group_id, priority DESC, created_on, start_after) WHERE state < 'active' AND NOT blocked AND group_id IS NOT NULL"
        )
    },
}];

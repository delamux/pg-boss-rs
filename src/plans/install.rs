use super::{
    job_table::{self, BASE_JOB_TABLE, COMMON_JOB_TABLE, QUEUE_NAME_CHECK},
    sql::{dollar_quoted, literal, locked},
};
use crate::domain::{JobState, QueuePolicy, SchemaName, defaults};

pub(crate) const CLOCK_FUNCTION_BODY: &str = "SELECT pg_catalog.now();";
const QUEUE_STATS_PARTITION_DAYS_AHEAD: u32 = 1;

pub(crate) fn install(schema: &SchemaName) -> String {
    install_with(schema, true)
}

/// The install script; without `create_schema` the schema must already exist.
/// Schemas holding a pg-boss install whose names differ from $1 only in case.
pub(crate) fn schema_case_variants() -> String {
    "SELECT n.nspname::text
    FROM pg_namespace n
    JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = 'version' AND c.relkind IN ('r', 'p')
    WHERE lower(n.nspname) = lower($1) AND n.nspname <> $1
    ORDER BY n.nspname"
        .to_string()
}

pub(crate) fn install_with(schema: &SchemaName, create_schema: bool) -> String {
    locked(
        schema,
        [
            match create_schema {
                true => format!("CREATE SCHEMA IF NOT EXISTS {schema}"),
                false => String::new(),
            },
            job_state_enum(schema),
            clock_function(schema),
            version_table(schema),
            queue_table(schema),
            schedule_table(schema),
            subscription_table(schema),
            bam_table(schema),
            job_table_format_function(schema),
            job_table_run_function(schema),
            job_table_run_async_function(schema),
            job_table(schema),
            job_table::primary_key(schema),
            common_job_table(schema),
            warning_table(schema),
            format!("CREATE INDEX warning_i1 ON {schema}.warning (created_on DESC)"),
            queue_stats_table(schema),
            format!(
                "CREATE INDEX queue_stats_i1 ON {schema}.queue_stats (name, captured_on DESC) INCLUDE (deferred_count, queued_count, ready_count, active_count, failed_count, total_count)"
            ),
            ensure_queue_stats_partitions(schema),
            job_dependency_table(schema),
            format!(
                "CREATE INDEX IF NOT EXISTS job_dep_parent_idx ON {schema}.job_dependency (parent_name, parent_id)"
            ),
            instance_table(schema),
            create_queue_function(schema),
            delete_queue_function(schema),
            format!(
                "INSERT INTO {schema}.version(version) VALUES ('{}')",
                defaults::SCHEMA_VERSION
            ),
        ],
        None,
    )
}

pub(crate) fn version_table_exists(schema: &SchemaName) -> String {
    format!("SELECT to_regclass('{schema}.version')::text as name")
}

pub(crate) fn get_version(schema: &SchemaName) -> String {
    format!("SELECT version from {schema}.version")
}

fn job_state_enum(schema: &SchemaName) -> String {
    let states = JobState::ALL
        .iter()
        .map(|state| format!("'{state}'"))
        .collect::<Vec<_>>()
        .join(", ");
    format!("CREATE TYPE {schema}.job_state AS ENUM ({states})")
}

pub(crate) fn clock_function(schema: &SchemaName) -> String {
    format!(
        "CREATE FUNCTION {schema}.job_now()
    RETURNS timestamp with time zone AS
    $$
      {CLOCK_FUNCTION_BODY}
    $$
    LANGUAGE sql STABLE"
    )
}

fn version_table(schema: &SchemaName) -> String {
    format!(
        "CREATE TABLE {schema}.version (
      version int primary key,
      cron_on timestamp with time zone,
      bam_on timestamp with time zone,
      flow_on timestamp with time zone,
      reindex_on timestamp with time zone,
      monitor_backoff_on timestamp with time zone
    )"
    )
}

fn queue_table(schema: &SchemaName) -> String {
    format!(
        "CREATE TABLE {schema}.queue (
      name text NOT NULL,
      policy text NOT NULL,
      retry_limit int NOT NULL,
      retry_delay int NOT NULL,
      retry_backoff bool NOT NULL,
      retry_delay_max int,
      expire_seconds int NOT NULL,
      retention_seconds int NOT NULL,
      deletion_seconds int NOT NULL,
      dead_letter text REFERENCES {schema}.queue (name) CHECK (dead_letter IS DISTINCT FROM name),
      partition bool NOT NULL,
      table_name text NOT NULL,
      deferred_count int NOT NULL default 0,
      blocked_count int NOT NULL default 0,
      queued_count int NOT NULL default 0,
      ready_count int NOT NULL default 0,
      warning_queued int NOT NULL default 0,
      active_count int NOT NULL default 0,
      failed_count int NOT NULL default 0,
      total_count int NOT NULL default 0,
      retained_count int,
      retained_on timestamp with time zone,
      created_delta int NOT NULL default 0,
      completed_delta int NOT NULL default 0,
      failed_delta int NOT NULL default 0,
      delta_on timestamp with time zone,
      delta_seconds int,
      wait_bins int[],
      run_bins int[],
      ready_oldest_seconds int,
      ready_history int[] NOT NULL default '{{}}',
      heartbeat_seconds int,
      notify bool NOT NULL DEFAULT false,
      paused_on timestamp with time zone,
      singletons_active text[],
      monitor_claim_on timestamp with time zone,
      monitor_on timestamp with time zone,
      maintain_on timestamp with time zone,
      created_on timestamp with time zone not null default now(),
      updated_on timestamp with time zone not null default now(),
      PRIMARY KEY (name)
    )"
    )
}

fn schedule_table(schema: &SchemaName) -> String {
    format!(
        "CREATE TABLE {schema}.schedule (
      name text REFERENCES {schema}.queue ON DELETE CASCADE,
      key text not null DEFAULT '',
      kind text not null DEFAULT 'cron' CHECK (kind IN ('cron', 'rrule')),
      cron text not null,
      timezone text DEFAULT 'UTC',
      data jsonb,
      options jsonb,
      created_on timestamp with time zone not null default now(),
      updated_on timestamp with time zone not null default now(),
      last_job_id uuid,
      sent_on timestamp with time zone,
      PRIMARY KEY (name, key)
    )"
    )
}

fn subscription_table(schema: &SchemaName) -> String {
    format!(
        "CREATE TABLE {schema}.subscription (
      event text not null,
      name text not null REFERENCES {schema}.queue ON DELETE CASCADE,
      created_on timestamp with time zone not null default now(),
      updated_on timestamp with time zone not null default now(),
      PRIMARY KEY(event, name)
    )"
    )
}

fn bam_table(schema: &SchemaName) -> String {
    format!(
        "CREATE TABLE {schema}.bam (
      id uuid PRIMARY KEY default gen_random_uuid(),
      name text NOT NULL,
      version int NOT NULL,
      status text NOT NULL DEFAULT 'pending',
      queue text,
      table_name text NOT NULL,
      command text NOT NULL,
      error text,
      created_on timestamp with time zone NOT NULL DEFAULT clock_timestamp(),
      started_on timestamp with time zone,
      completed_on timestamp with time zone
    )"
    )
}

pub(crate) fn job_table_format_function(schema: &SchemaName) -> String {
    format!(
        r"CREATE FUNCTION {schema}.job_table_format(command text, table_name text)
    RETURNS text AS
    $$
      SELECT format(
        regexp_replace(
          regexp_replace(command, '\.job\y', '.%1$I', 'g'),
          '\yjob_i(\d+)', '%1$s_i\1', 'g'
        ),
        table_name
      );
    $$
    LANGUAGE sql IMMUTABLE"
    )
}

pub(crate) fn job_table_run_function(schema: &SchemaName) -> String {
    format!(
        "CREATE FUNCTION {schema}.job_table_run(command text, tbl_name text DEFAULT NULL, queue_name text DEFAULT NULL)
    RETURNS VOID AS
    $$
    DECLARE
      tbl RECORD;
    BEGIN
      IF queue_name IS NOT NULL THEN
        SELECT table_name INTO tbl_name FROM {schema}.queue WHERE name = queue_name;
      END IF;

      IF tbl_name IS NOT NULL THEN
        EXECUTE {schema}.job_table_format(command, tbl_name);
        RETURN;
      END IF;

      EXECUTE {schema}.job_table_format(command, '{COMMON_JOB_TABLE}');

      FOR tbl IN SELECT table_name FROM {schema}.queue WHERE partition = true
      LOOP
        EXECUTE {schema}.job_table_format(command, tbl.table_name);
      END LOOP;
    END;
    $$
    LANGUAGE plpgsql"
    )
}

pub(crate) fn job_table_run_async_function(schema: &SchemaName) -> String {
    format!(
        "CREATE FUNCTION {schema}.job_table_run_async(command_name text, version int, command text, tbl_name text DEFAULT NULL, queue_name text DEFAULT NULL)
    RETURNS VOID AS
    $$
    BEGIN
      IF queue_name IS NOT NULL THEN
        SELECT table_name INTO tbl_name FROM {schema}.queue WHERE name = queue_name;
      END IF;

      IF tbl_name IS NOT NULL THEN
        INSERT INTO {schema}.bam (name, version, status, queue, table_name, command)
        VALUES (command_name, version, 'pending', queue_name, tbl_name, {schema}.job_table_format(command, tbl_name));
        RETURN;
      END IF;

      INSERT INTO {schema}.bam (name, version, status, queue, table_name, command)
      SELECT command_name, version, 'pending', NULL, '{COMMON_JOB_TABLE}', {schema}.job_table_format(command, '{COMMON_JOB_TABLE}')
      UNION ALL
      SELECT command_name, version, 'pending', queue.name, queue.table_name, {schema}.job_table_format(command, queue.table_name)
      FROM {schema}.queue
      WHERE partition = true;
    END;
    $$
    LANGUAGE plpgsql"
    )
}

fn job_table(schema: &SchemaName) -> String {
    format!(
        "CREATE TABLE {schema}.{BASE_JOB_TABLE} (
      id uuid not null default gen_random_uuid(),
      name text not null,
      priority integer not null default(0),
      data jsonb,
      state {schema}.job_state not null default '{created}',
      retry_limit integer not null default {retry_limit},
      retry_count integer not null default 0,
      retry_delay integer not null default {retry_delay},
      retry_backoff boolean not null default false,
      retry_delay_max integer,
      expire_seconds int not null default {expire},
      deletion_seconds int not null default {deletion},
      singleton_key text,
      singleton_on timestamp without time zone,
      group_id text,
      group_tier text,
      start_after timestamp with time zone not null default now(),
      created_on timestamp with time zone not null default now(),
      started_on timestamp with time zone,
      completed_on timestamp with time zone,
      keep_until timestamp with time zone NOT NULL default now() + interval '{retention}',
      output jsonb,
      dead_letter text,
      policy text,
      heartbeat_on timestamp with time zone,
      heartbeat_seconds int,
      blocked boolean not null default false,
      blocking boolean not null default false,
      pending_dependencies int not null default 0,
      source_name text,
      source_id uuid,
      source_created_on timestamp with time zone,
      source_retry_count int,
      source_output jsonb,
      source_root_id uuid,
      trace_context jsonb,
      upsert_by_key bool
    ) PARTITION BY LIST (name)",
        created = JobState::Created,
        retry_limit = defaults::RETRY_LIMIT,
        retry_delay = defaults::RETRY_DELAY_SECONDS,
        expire = defaults::EXPIRE_SECONDS,
        deletion = defaults::DELETION_SECONDS,
        retention = defaults::RETENTION_SECONDS,
    )
}

fn common_job_table(schema: &SchemaName) -> String {
    let objects = std::iter::once(job_table::primary_key(schema))
        .chain(job_table::foreign_keys(schema))
        .chain(
            QueuePolicy::ALL
                .into_iter()
                .flat_map(|policy| job_table::policy_objects(schema, policy)),
        )
        .chain(job_table::shared_indexes(schema))
        .map(|command| {
            format!(
                "SELECT {schema}.job_table_run({}, '{COMMON_JOB_TABLE}')",
                dollar_quoted(&command)
            )
        });
    std::iter::once(format!(
        "CREATE TABLE {schema}.{COMMON_JOB_TABLE} (LIKE {schema}.{BASE_JOB_TABLE} INCLUDING GENERATED INCLUDING DEFAULTS)"
    ))
    .chain(objects)
    .chain(std::iter::once(format!(
        "ALTER TABLE {schema}.{BASE_JOB_TABLE} ATTACH PARTITION {schema}.{COMMON_JOB_TABLE} DEFAULT"
    )))
    .collect::<Vec<_>>()
    .join(";\n")
}

fn warning_table(schema: &SchemaName) -> String {
    format!(
        "CREATE TABLE {schema}.warning (
      id uuid PRIMARY KEY default gen_random_uuid(),
      type text NOT NULL,
      message text NOT NULL,
      data jsonb,
      created_on timestamp with time zone NOT NULL DEFAULT now()
    )"
    )
}

fn queue_stats_table(schema: &SchemaName) -> String {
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
      created_delta   int,
      completed_delta int,
      failed_delta    int,
      delta_seconds   int,
      delta_on        timestamptz,
      wait_bins       int[],
      run_bins        int[],
      ready_oldest_seconds int,
      captured_on timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (id, captured_on)
    ) PARTITION BY RANGE (captured_on)"
    )
}

pub(crate) fn ensure_queue_stats_partitions(schema: &SchemaName) -> String {
    format!(
        "DO $$
    DECLARE
      d date;
      i int;
      part_name text;
    BEGIN
      FOR i IN 0..{QUEUE_STATS_PARTITION_DAYS_AHEAD} LOOP
        d := ({schema}.job_now() AT TIME ZONE 'UTC')::date + i;
        part_name := 'queue_stats_' || to_char(d, 'YYYYMMDD');
        IF NOT EXISTS (
          SELECT 1 FROM pg_class c
          JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE n.nspname = {schema_literal} AND c.relname = part_name
        ) THEN
          LOCK TABLE ONLY {schema}.queue_stats IN ACCESS EXCLUSIVE MODE;
          EXECUTE format(
            'CREATE TABLE IF NOT EXISTS {schema}.%I PARTITION OF {schema}.queue_stats FOR VALUES FROM (%L) TO (%L)',
            part_name,
            to_char(d, 'YYYY-MM-DD') || ' 00:00:00+00',
            to_char(d + 1, 'YYYY-MM-DD') || ' 00:00:00+00'
          );
        END IF;
      END LOOP;
    END;
    $$",
        schema_literal = literal(schema.resolved())
    )
}

fn job_dependency_table(schema: &SchemaName) -> String {
    format!(
        "CREATE TABLE {schema}.job_dependency (
      child_name text NOT NULL,
      child_id uuid NOT NULL,
      parent_name text NOT NULL,
      parent_id uuid NOT NULL,
      PRIMARY KEY (child_name, child_id, parent_name, parent_id)
    )"
    )
}

fn instance_table(schema: &SchemaName) -> String {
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
    )
}

pub(crate) fn create_queue_function(schema: &SchemaName) -> String {
    let execute = |command: String| {
        format!(
            "      EXECUTE {schema}.job_table_format({}, tablename);",
            dollar_quoted(&command)
        )
    };
    let base_objects = std::iter::once(job_table::primary_key(schema))
        .chain(job_table::foreign_keys(schema))
        .chain(job_table::shared_indexes(schema))
        .map(execute)
        .collect::<Vec<_>>()
        .join("\n");
    let policy_branches = QueuePolicy::ALL
        .into_iter()
        .map(|policy| {
            (
                policy,
                job_table::policy_objects(schema, policy),
            )
        })
        .filter(|(_, objects)| !objects.is_empty())
        .enumerate()
        .map(|(position, (policy, objects))| {
            let keyword = if position == 0 { "IF" } else { "ELSIF" };
            let body = objects
                .into_iter()
                .map(execute)
                .collect::<Vec<_>>()
                .join("\n");
            format!("      {keyword} options->>'policy' = '{policy}' THEN\n{body}")
        })
        .collect::<Vec<_>>()
        .join("\n");
    format!(
        "CREATE FUNCTION {schema}.create_queue(queue_name text, options jsonb)
    RETURNS VOID AS
    $$
    DECLARE
      tablename varchar := CASE WHEN options->>'partition' = 'true'
                            THEN 'j' || encode(sha224(queue_name::bytea), 'hex')
                            ELSE '{COMMON_JOB_TABLE}'
                            END;
      queue_created_on timestamptz;
    BEGIN
      WITH q as (
        INSERT INTO {schema}.queue (
          name, policy, retry_limit, retry_delay, retry_backoff, retry_delay_max,
          expire_seconds, retention_seconds, deletion_seconds, warning_queued, dead_letter,
          partition, table_name, heartbeat_seconds, notify, created_on, updated_on
        )
        VALUES (
          queue_name,
          options->>'policy',
          COALESCE((options->>'retryLimit')::int, {retry_limit}),
          COALESCE((options->>'retryDelay')::int, {retry_delay}),
          COALESCE((options->>'retryBackoff')::bool, false),
          (options->>'retryDelayMax')::int,
          COALESCE((options->>'expireInSeconds')::int, {expire}),
          COALESCE((options->>'retentionSeconds')::int, {retention}),
          COALESCE((options->>'deleteAfterSeconds')::int, {deletion}),
          COALESCE((options->>'warningQueueSize')::int, {warning}),
          options->>'deadLetter',
          COALESCE((options->>'partition')::bool, false),
          tablename,
          (options->>'heartbeatSeconds')::int,
          COALESCE((options->>'notify')::bool, false),
          {schema}.job_now(),
          {schema}.job_now()
        )
        ON CONFLICT DO NOTHING
        RETURNING created_on
      )
      SELECT created_on into queue_created_on from q;

      IF queue_created_on IS NULL OR options->>'partition' IS DISTINCT FROM 'true' THEN
        RETURN;
      END IF;

      EXECUTE format('CREATE TABLE {schema}.%I (LIKE {schema}.{BASE_JOB_TABLE} INCLUDING DEFAULTS)', tablename);

{base_objects}

{policy_branches}
      END IF;

      EXECUTE format('ALTER TABLE {schema}.%I ADD CONSTRAINT {QUEUE_NAME_CHECK} CHECK (name=%L)', tablename, queue_name);
      EXECUTE format('ALTER TABLE {schema}.{BASE_JOB_TABLE} ATTACH PARTITION {schema}.%I FOR VALUES IN (%L)', tablename, queue_name);
    END;
    $$
    LANGUAGE plpgsql",
        retry_limit = defaults::RETRY_LIMIT,
        retry_delay = defaults::RETRY_DELAY_SECONDS,
        expire = defaults::EXPIRE_SECONDS,
        retention = defaults::RETENTION_SECONDS,
        deletion = defaults::DELETION_SECONDS,
        warning = defaults::WARNING_QUEUE_SIZE,
    )
}

fn delete_queue_function(schema: &SchemaName) -> String {
    format!(
        "CREATE FUNCTION {schema}.delete_queue(queue_name text)
    RETURNS VOID AS
    $$
    DECLARE
      v_table varchar;
      v_partition bool;
    BEGIN
      SELECT table_name, partition
      FROM {schema}.queue
      WHERE name = queue_name
      INTO v_table, v_partition;

      IF v_partition THEN
        EXECUTE format('DROP TABLE IF EXISTS {schema}.%I', v_table);
      ELSE
        EXECUTE format('DELETE FROM {schema}.%I WHERE name = %L', v_table, queue_name);
      END IF;

      DELETE FROM {schema}.queue WHERE name = queue_name;
    END;
    $$
    LANGUAGE plpgsql"
    )
}

/// The functions an install creates, with their argument types, as `DROP FUNCTION` names them.
const INSTALLED_FUNCTIONS: [&str; 6] = [
    "create_queue(text, jsonb)",
    "delete_queue(text)",
    "job_now()",
    "job_table_format(text, text)",
    "job_table_run(text, text, text)",
    "job_table_run_async(text, integer, text, text, text)",
];

/// The tables an install creates. Dropping `job` drops every queue partition with it.
const INSTALLED_TABLES: [&str; 11] = [
    "bam",
    "instance",
    BASE_JOB_TABLE,
    COMMON_JOB_TABLE,
    "job_dependency",
    "queue",
    "queue_stats",
    "schedule",
    "subscription",
    "version",
    "warning",
];

/// Removes every object an install creates, for a schema pg-boss shares with other objects.
/// Functions go first, since a function body can name the tables.
pub(crate) fn uninstall(schema: &SchemaName) -> String {
    let qualified = |names: &[&str]| {
        names
            .iter()
            .map(|name| format!("{schema}.{name}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    [
        format!(
            "DROP FUNCTION IF EXISTS {};",
            qualified(&INSTALLED_FUNCTIONS)
        ),
        format!(
            "DROP TABLE IF EXISTS {};",
            qualified(&INSTALLED_TABLES)
        ),
        format!("DROP TYPE IF EXISTS {schema}.job_state;"),
    ]
    .join("\n")
}

/// Each partitioned queue's table and policy.
pub(crate) fn partitioned_queue_tables(schema: &SchemaName) -> String {
    format!("SELECT table_name, policy FROM {schema}.queue WHERE partition = true ORDER BY name")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn install_runs_in_one_locked_transaction() {
        let sql = install(&SchemaName::default());
        assert!(sql.starts_with("BEGIN;"));
        assert!(sql.contains("pg_advisory_xact_lock"));
        assert!(sql.contains("INSERT INTO pgboss.version(version) VALUES ('49')"));
    }

    #[test]
    fn job_state_enum_lists_states_in_order() {
        assert_eq!(
            job_state_enum(&SchemaName::default()),
            "CREATE TYPE pgboss.job_state AS ENUM ('created', 'retry', 'active', 'completed', 'cancelled', 'failed')"
        );
    }

    #[test]
    fn create_queue_function_branches_on_every_restricting_policy() {
        let sql = create_queue_function(&SchemaName::default());
        assert!(sql.contains("IF options->>'policy' = 'short' THEN"));
        assert!(sql.contains("ELSIF options->>'policy' = 'key_strict_fifo' THEN"));
        assert!(!sql.contains("'standard' THEN"));
    }

    #[test]
    fn uninstall_drops_functions_then_tables_then_the_state_type() {
        let sql = uninstall(&SchemaName::default());
        let lines: Vec<&str> = sql.lines().collect();
        assert_eq!(lines.len(), 3);
        assert!(lines[0].starts_with("DROP FUNCTION IF EXISTS pgboss.create_queue(text, jsonb), "));
        assert!(lines[1].contains("pgboss.job_common, pgboss.job_dependency"));
        assert_eq!(
            lines[2],
            "DROP TYPE IF EXISTS pgboss.job_state;"
        );
    }
}

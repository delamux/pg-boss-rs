
    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
CREATE SCHEMA IF NOT EXISTS mig_template;

    CREATE TYPE mig_template.job_state AS ENUM (
      'created',
      'retry',
      'active',
      'completed',
      'cancelled',
      'failed'
    )
  ;

    CREATE FUNCTION mig_template.job_now()
    RETURNS timestamp with time zone AS
    $$
      SELECT pg_catalog.now();
    $$
    LANGUAGE sql STABLE;
  ;

    CREATE TABLE mig_template.version (
      version int primary key,
      cron_on timestamp with time zone,
      bam_on timestamp with time zone,
      flow_on timestamp with time zone,
      reindex_on timestamp with time zone,
      monitor_backoff_on timestamp with time zone
    )
  ;

    CREATE TABLE mig_template.queue (
      name text NOT NULL,
      policy text NOT NULL,
      retry_limit int NOT NULL,
      retry_delay int NOT NULL,
      retry_backoff bool NOT NULL,
      retry_delay_max int,
      expire_seconds int NOT NULL,
      retention_seconds int NOT NULL,
      deletion_seconds int NOT NULL,
      dead_letter text REFERENCES mig_template.queue (name) CHECK (dead_letter IS DISTINCT FROM name),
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
      ready_history int[] NOT NULL default '{}',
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
    )
  ;

    CREATE TABLE mig_template.schedule (
      name text REFERENCES mig_template.queue ON DELETE CASCADE,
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
    )
  ;

    CREATE TABLE mig_template.subscription (
      event text not null,
      name text not null REFERENCES mig_template.queue ON DELETE CASCADE,
      created_on timestamp with time zone not null default now(),
      updated_on timestamp with time zone not null default now(),
      PRIMARY KEY(event, name)
    )
  ;

    CREATE TABLE mig_template.bam (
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
    )
  ;

    CREATE FUNCTION mig_template.job_table_format(command text, table_name text)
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
    LANGUAGE sql IMMUTABLE;
  ;

    CREATE FUNCTION mig_template.job_table_run(command text, tbl_name text DEFAULT NULL, queue_name text DEFAULT NULL)
    RETURNS VOID AS
    $$
    DECLARE
      tbl RECORD;
    BEGIN
      IF queue_name IS NOT NULL THEN
        SELECT table_name INTO tbl_name FROM mig_template.queue WHERE name = queue_name;
      END IF;

      IF tbl_name IS NOT NULL THEN
        EXECUTE mig_template.job_table_format(command, tbl_name);
        RETURN;
      END IF;

      EXECUTE mig_template.job_table_format(command, 'job_common');

      FOR tbl IN SELECT table_name FROM mig_template.queue WHERE partition = true
      LOOP
        EXECUTE mig_template.job_table_format(command, tbl.table_name);
      END LOOP;
    END;
    $$
    LANGUAGE plpgsql;
  ;

    CREATE FUNCTION mig_template.job_table_run_async(command_name text, version int, command text, tbl_name text DEFAULT NULL, queue_name text DEFAULT NULL)
    RETURNS VOID AS
    $$
    BEGIN
      IF queue_name IS NOT NULL THEN
        SELECT table_name INTO tbl_name FROM mig_template.queue WHERE name = queue_name;
      END IF;

      IF tbl_name IS NOT NULL THEN
        INSERT INTO mig_template.bam (name, version, status, queue, table_name, command)
        VALUES (
          command_name,
          version,
          'pending',
          queue_name,
          tbl_name,
          mig_template.job_table_format(command, tbl_name)
        );
        RETURN;
      END IF;

      INSERT INTO mig_template.bam (name, version, status, queue, table_name, command)
      SELECT
        command_name,
        version,
        'pending',
        NULL,
        'job_common',
        mig_template.job_table_format(command, 'job_common')
      UNION ALL
      SELECT
        command_name,
        version,
        'pending',
        queue.name,
        queue.table_name,
        mig_template.job_table_format(command, queue.table_name)
      FROM mig_template.queue
      WHERE partition = true;
    END;
    $$
    LANGUAGE plpgsql;
  ;

    CREATE TABLE mig_template.job (
      id uuid not null default gen_random_uuid(),
      name text not null,
      priority integer not null default(0),
      data jsonb,
      state mig_template.job_state not null default 'created',
      retry_limit integer not null default 2,
      retry_count integer not null default 0,
      retry_delay integer not null default 0,
      retry_backoff boolean not null default false,
      retry_delay_max integer,
      expire_seconds int not null default 900,
      deletion_seconds int not null default 604800,
      singleton_key text,
      singleton_on timestamp without time zone,
      group_id text,
      group_tier text,
      start_after timestamp with time zone not null default now(),
      created_on timestamp with time zone not null default now(),
      started_on timestamp with time zone,
      completed_on timestamp with time zone,
      keep_until timestamp with time zone NOT NULL default now() + interval '1209600',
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
    ) PARTITION BY LIST (name)
  ;
ALTER TABLE mig_template.job ADD PRIMARY KEY (name, id);

    CREATE TABLE mig_template.job_common (LIKE mig_template.job INCLUDING GENERATED INCLUDING DEFAULTS);

    SELECT mig_template.job_table_run($cmd$ALTER TABLE mig_template.job ADD PRIMARY KEY (name, id)$cmd$, 'job_common');
    SELECT mig_template.job_table_run($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT q_fkey FOREIGN KEY (name) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, 'job_common');
    SELECT mig_template.job_table_run($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT dlq_fkey FOREIGN KEY (dead_letter) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, 'job_common');
    SELECT mig_template.job_table_run($cmd$CREATE UNIQUE INDEX job_i1 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'created' AND policy = 'short'$cmd$, 'job_common');
    SELECT mig_template.job_table_run($cmd$CREATE UNIQUE INDEX job_i2 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'active' AND policy = 'singleton'$cmd$, 'job_common');
    SELECT mig_template.job_table_run($cmd$CREATE UNIQUE INDEX job_i3 ON mig_template.job (name, state, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'stately'$cmd$, 'job_common');
    SELECT mig_template.job_table_run($cmd$CREATE UNIQUE INDEX job_i6 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'exclusive'$cmd$, 'job_common');
    SELECT mig_template.job_table_run($cmd$CREATE UNIQUE INDEX job_i8 ON mig_template.job (name, singleton_key) WHERE state IN ('active', 'retry', 'failed') AND policy = 'key_strict_fifo'$cmd$, 'job_common');
    SELECT mig_template.job_table_run($cmd$CREATE INDEX job_i10 ON mig_template.job (name, singleton_key, state DESC, created_on, id) INCLUDE (start_after) WHERE state < 'active' AND NOT blocked AND policy = 'key_strict_fifo'$cmd$, 'job_common');
    SELECT mig_template.job_table_run($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT job_key_strict_fifo_singleton_key_check CHECK (NOT (policy = 'key_strict_fifo' AND singleton_key IS NULL))$cmd$, 'job_common');
    SELECT mig_template.job_table_run($cmd$CREATE UNIQUE INDEX job_i4 ON mig_template.job (name, singleton_on, COALESCE(singleton_key, '')) WHERE state <> 'cancelled' AND singleton_on IS NOT NULL$cmd$, 'job_common');
    SELECT mig_template.job_table_run($cmd$CREATE INDEX job_i11 ON mig_template.job (name, priority DESC, created_on, start_after) WHERE state < 'active' AND NOT blocked$cmd$, 'job_common');
    SELECT mig_template.job_table_run($cmd$CREATE INDEX job_i7 ON mig_template.job (name, group_id) WHERE state = 'active' AND group_id IS NOT NULL$cmd$, 'job_common');
    SELECT mig_template.job_table_run($cmd$CREATE INDEX job_i9 ON mig_template.job (name, id) WHERE blocking AND state = 'completed'$cmd$, 'job_common');
    SELECT mig_template.job_table_run($cmd$CREATE INDEX job_i12 ON mig_template.job (source_root_id) WHERE source_root_id IS NOT NULL$cmd$, 'job_common');
    SELECT mig_template.job_table_run($cmd$CREATE UNIQUE INDEX job_i13 ON mig_template.job (name, singleton_key) WHERE state = 'created' AND upsert_by_key$cmd$, 'job_common');
    SELECT mig_template.job_table_run($cmd$CREATE INDEX job_i14 ON mig_template.job (name, state, blocked, start_after) WHERE state IN ('created', 'retry', 'active', 'failed')$cmd$, 'job_common');
    SELECT mig_template.job_table_run($cmd$CREATE INDEX job_i15 ON mig_template.job (name, created_on)$cmd$, 'job_common');
    SELECT mig_template.job_table_run($cmd$CREATE INDEX job_i16 ON mig_template.job (name, completed_on) WHERE completed_on IS NOT NULL$cmd$, 'job_common');
    SELECT mig_template.job_table_run($cmd$CREATE INDEX job_i17 ON mig_template.job (name, singleton_key, created_on) WHERE state < 'active' AND singleton_key IS NOT NULL$cmd$, 'job_common');
    SELECT mig_template.job_table_run($cmd$CREATE INDEX job_i18 ON mig_template.job (name, group_id, priority DESC, created_on, start_after) WHERE state < 'active' AND NOT blocked AND group_id IS NOT NULL$cmd$, 'job_common');

    ALTER TABLE mig_template.job ATTACH PARTITION mig_template.job_common DEFAULT;
  ;

    CREATE TABLE mig_template.warning (
      id uuid PRIMARY KEY default gen_random_uuid(),
      type text NOT NULL,
      message text NOT NULL,
      data jsonb,
      created_on timestamp with time zone NOT NULL DEFAULT now()
    )
  ;
CREATE INDEX warning_i1 ON mig_template.warning (created_on DESC);

    CREATE TABLE mig_template.queue_stats (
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
    ) PARTITION BY RANGE (captured_on)
  ;
CREATE INDEX queue_stats_i1 ON mig_template.queue_stats (name, captured_on DESC) INCLUDE (deferred_count, queued_count, ready_count, active_count, failed_count, total_count);
;

    DO $$
    DECLARE
      d date;
      i int;
      part_name text;
    BEGIN
      FOR i IN 0..1 LOOP
        d := (mig_template.job_now() AT TIME ZONE 'UTC')::date + i;
        part_name := 'queue_stats_' || to_char(d, 'YYYYMMDD');
        IF NOT EXISTS (
          SELECT 1 FROM pg_class c
          JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE n.nspname = E'mig_template' AND c.relname = part_name
        ) THEN
          LOCK TABLE ONLY mig_template.queue_stats IN ACCESS EXCLUSIVE MODE;
          EXECUTE format(
            'CREATE TABLE IF NOT EXISTS mig_template.%I PARTITION OF mig_template.queue_stats FOR VALUES FROM (%L) TO (%L)',
            part_name,
            to_char(d, 'YYYY-MM-DD') || ' 00:00:00+00',
            to_char(d + 1, 'YYYY-MM-DD') || ' 00:00:00+00'
          );
        END IF;
      END LOOP;
    END;
    $$
  ;

    CREATE TABLE mig_template.job_dependency (
      child_name text NOT NULL,
      child_id uuid NOT NULL,
      parent_name text NOT NULL,
      parent_id uuid NOT NULL,
      PRIMARY KEY (child_name, child_id, parent_name, parent_id)
    )
  ;
CREATE INDEX IF NOT EXISTS job_dep_parent_idx ON mig_template.job_dependency (parent_name, parent_id);

    CREATE TABLE mig_template.instance (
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
      config jsonb NOT NULL DEFAULT '{}'::jsonb,
      crash_restarts int NOT NULL DEFAULT 0,
      crash_restarts_since timestamptz,
      started_on timestamptz NOT NULL DEFAULT now(),
      heartbeat_on timestamptz NOT NULL DEFAULT now(),
      stopped_on timestamptz
    )
  ;

    CREATE FUNCTION mig_template.create_queue(queue_name text, options jsonb)
    RETURNS VOID AS
    $$
    DECLARE
      tablename varchar := CASE WHEN options->>'partition' = 'true'
                            THEN 'j' || encode(sha224(queue_name::bytea), 'hex')
                            ELSE 'job_common'
                            END;
      queue_created_on timestamptz;
    BEGIN

      WITH q as (
        INSERT INTO mig_template.queue (
          name,
          policy,
          retry_limit,
          retry_delay,
          retry_backoff,
          retry_delay_max,
          expire_seconds,
          retention_seconds,
          deletion_seconds,
          warning_queued,
          dead_letter,
          partition,
          table_name,
          heartbeat_seconds,
          notify,
          created_on,
          updated_on
        )
        VALUES (
          queue_name,
          options->>'policy',
          COALESCE((options->>'retryLimit')::int, 2),
          COALESCE((options->>'retryDelay')::int, 0),
          COALESCE((options->>'retryBackoff')::bool, false),
          (options->>'retryDelayMax')::int,
          COALESCE((options->>'expireInSeconds')::int, 900),
          COALESCE((options->>'retentionSeconds')::int, 1209600),
          COALESCE((options->>'deleteAfterSeconds')::int, 604800),
          COALESCE((options->>'warningQueueSize')::int, 0),
          options->>'deadLetter',
          COALESCE((options->>'partition')::bool, false),
          tablename,
          (options->>'heartbeatSeconds')::int,
          COALESCE((options->>'notify')::bool, false),
          mig_template.job_now(),
          mig_template.job_now()
        )
        ON CONFLICT DO NOTHING
        RETURNING created_on
      )
      SELECT created_on into queue_created_on from q;

      IF queue_created_on IS NULL OR options->>'partition' IS DISTINCT FROM 'true' THEN
        RETURN;
      END IF;

      EXECUTE format('CREATE TABLE mig_template.%I (LIKE mig_template.job INCLUDING DEFAULTS)', tablename);

      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD PRIMARY KEY (name, id)$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT q_fkey FOREIGN KEY (name) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT dlq_fkey FOREIGN KEY (dead_letter) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);

      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i11 ON mig_template.job (name, priority DESC, created_on, start_after) WHERE state < 'active' AND NOT blocked$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i4 ON mig_template.job (name, singleton_on, COALESCE(singleton_key, '')) WHERE state <> 'cancelled' AND singleton_on IS NOT NULL$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i7 ON mig_template.job (name, group_id) WHERE state = 'active' AND group_id IS NOT NULL$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i9 ON mig_template.job (name, id) WHERE blocking AND state = 'completed'$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i12 ON mig_template.job (source_root_id) WHERE source_root_id IS NOT NULL$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i13 ON mig_template.job (name, singleton_key) WHERE state = 'created' AND upsert_by_key$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i14 ON mig_template.job (name, state, blocked, start_after) WHERE state IN ('created', 'retry', 'active', 'failed')$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i15 ON mig_template.job (name, created_on)$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i16 ON mig_template.job (name, completed_on) WHERE completed_on IS NOT NULL$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i17 ON mig_template.job (name, singleton_key, created_on) WHERE state < 'active' AND singleton_key IS NOT NULL$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i18 ON mig_template.job (name, group_id, priority DESC, created_on, start_after) WHERE state < 'active' AND NOT blocked AND group_id IS NOT NULL$cmd$, tablename);

      IF options->>'policy' = 'short' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i1 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'created' AND policy = 'short'$cmd$, tablename);
      ELSIF options->>'policy' = 'singleton' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i2 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'active' AND policy = 'singleton'$cmd$, tablename);
      ELSIF options->>'policy' = 'stately' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i3 ON mig_template.job (name, state, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'stately'$cmd$, tablename);
      ELSIF options->>'policy' = 'exclusive' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i6 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'exclusive'$cmd$, tablename);
      ELSIF options->>'policy' = 'key_strict_fifo' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i8 ON mig_template.job (name, singleton_key) WHERE state IN ('active', 'retry', 'failed') AND policy = 'key_strict_fifo'$cmd$, tablename);
        EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i10 ON mig_template.job (name, singleton_key, state DESC, created_on, id) INCLUDE (start_after) WHERE state < 'active' AND NOT blocked AND policy = 'key_strict_fifo'$cmd$, tablename);
        EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT job_key_strict_fifo_singleton_key_check CHECK (NOT (policy = 'key_strict_fifo' AND singleton_key IS NULL))$cmd$, tablename);
      END IF;

      EXECUTE format('ALTER TABLE mig_template.%I ADD CONSTRAINT cjc CHECK (name=%L)', tablename, queue_name);
      EXECUTE format('ALTER TABLE mig_template.job ATTACH PARTITION mig_template.%I FOR VALUES IN (%L)', tablename, queue_name);
    END;
    $$
    LANGUAGE plpgsql;
  ;

    CREATE FUNCTION mig_template.delete_queue(queue_name text)
    RETURNS VOID AS
    $$
    DECLARE
      v_table varchar;
      v_partition bool;
    BEGIN
      
      SELECT table_name, partition
      FROM mig_template.queue
      WHERE name = queue_name
      INTO v_table, v_partition;

      IF v_partition THEN
        EXECUTE format('DROP TABLE IF EXISTS mig_template.%I', v_table);
      ELSE
        EXECUTE format('DELETE FROM mig_template.%I WHERE name = %L', v_table, queue_name);
      END IF;
    
      DELETE FROM mig_template.queue WHERE name = queue_name;
    END;
    $$
    LANGUAGE plpgsql;
  ;
INSERT INTO mig_template.version(version) VALUES ('49');
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-48) from mig_template.version;
DELETE FROM mig_template.bam WHERE version = 49 AND status <> 'completed';

    CREATE OR REPLACE FUNCTION mig_template.create_queue(queue_name text, options jsonb)
    RETURNS VOID AS
    $$
    DECLARE
    tablename varchar := CASE WHEN options->>'partition' = 'true'
    THEN 'j' || encode(sha224(queue_name::bytea), 'hex')
    ELSE 'job_common'
    END;
    queue_created_on timestamptz;
    BEGIN

    WITH q as (
    INSERT INTO mig_template.queue (
    name,
    policy,
    retry_limit,
    retry_delay,
    retry_backoff,
    retry_delay_max,
    expire_seconds,
    retention_seconds,
    deletion_seconds,
    warning_queued,
    dead_letter,
    partition,
    table_name,
    heartbeat_seconds,
    notify,
    created_on,
    updated_on
    )
    VALUES (
    queue_name,
    options->>'policy',
    COALESCE((options->>'retryLimit')::int, 2),
    COALESCE((options->>'retryDelay')::int, 0),
    COALESCE((options->>'retryBackoff')::bool, false),
    (options->>'retryDelayMax')::int,
    COALESCE((options->>'expireInSeconds')::int, 900),
    COALESCE((options->>'retentionSeconds')::int, 1209600),
    COALESCE((options->>'deleteAfterSeconds')::int, 604800),
    COALESCE((options->>'warningQueueSize')::int, 0),
    options->>'deadLetter',
    COALESCE((options->>'partition')::bool, false),
    tablename,
    (options->>'heartbeatSeconds')::int,
    COALESCE((options->>'notify')::bool, false),
    mig_template.job_now(),
    mig_template.job_now()
    )
    ON CONFLICT DO NOTHING
    RETURNING created_on
    )
    SELECT created_on into queue_created_on from q;

    IF queue_created_on IS NULL OR options->>'partition' IS DISTINCT FROM 'true' THEN
    RETURN;
    END IF;

    EXECUTE format('CREATE TABLE mig_template.%I (LIKE mig_template.job INCLUDING DEFAULTS)', tablename);

    EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD PRIMARY KEY (name, id)$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT q_fkey FOREIGN KEY (name) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT dlq_fkey FOREIGN KEY (dead_letter) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);

    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i11 ON mig_template.job (name, priority DESC, created_on, start_after) WHERE state < 'active' AND NOT blocked$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i4 ON mig_template.job (name, singleton_on, COALESCE(singleton_key, '')) WHERE state <> 'cancelled' AND singleton_on IS NOT NULL$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i7 ON mig_template.job (name, group_id) WHERE state = 'active' AND group_id IS NOT NULL$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i9 ON mig_template.job (name, id) WHERE blocking AND state = 'completed'$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i12 ON mig_template.job (source_root_id) WHERE source_root_id IS NOT NULL$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i13 ON mig_template.job (name, singleton_key) WHERE state = 'created' AND upsert_by_key$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i14 ON mig_template.job (name, state, blocked, start_after) WHERE state IN ('created', 'retry', 'active', 'failed')$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i15 ON mig_template.job (name, created_on)$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i16 ON mig_template.job (name, completed_on) WHERE completed_on IS NOT NULL$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i17 ON mig_template.job (name, singleton_key, created_on) WHERE state < 'active' AND singleton_key IS NOT NULL$cmd$, tablename);

    IF options->>'policy' = 'short' THEN
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i1 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'created' AND policy = 'short'$cmd$, tablename);
    ELSIF options->>'policy' = 'singleton' THEN
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i2 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'active' AND policy = 'singleton'$cmd$, tablename);
    ELSIF options->>'policy' = 'stately' THEN
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i3 ON mig_template.job (name, state, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'stately'$cmd$, tablename);
    ELSIF options->>'policy' = 'exclusive' THEN
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i6 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'exclusive'$cmd$, tablename);
    ELSIF options->>'policy' = 'key_strict_fifo' THEN
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i8 ON mig_template.job (name, singleton_key) WHERE state IN ('active', 'retry', 'failed') AND policy = 'key_strict_fifo'$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i10 ON mig_template.job (name, singleton_key, state DESC, created_on, id) INCLUDE (start_after) WHERE state < 'active' AND NOT blocked AND policy = 'key_strict_fifo'$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT job_key_strict_fifo_singleton_key_check CHECK (NOT (policy = 'key_strict_fifo' AND singleton_key IS NULL))$cmd$, tablename);
    END IF;

    EXECUTE format('ALTER TABLE mig_template.%I ADD CONSTRAINT cjc CHECK (name=%L)', tablename, queue_name);
    EXECUTE format('ALTER TABLE mig_template.job ATTACH PARTITION mig_template.%I FOR VALUES IN (%L)', tablename, queue_name);
    END;
    $$
    LANGUAGE plpgsql;
  ;
SELECT mig_template.job_table_run($cmd$DROP INDEX IF EXISTS mig_template.job_i18$cmd$);
UPDATE mig_template.version SET version = '48';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-47) from mig_template.version;
ALTER TABLE mig_template.queue DROP COLUMN paused_on;
UPDATE mig_template.version SET version = '47';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-46) from mig_template.version;
ALTER TABLE mig_template.schedule DROP COLUMN sent_on;
UPDATE mig_template.version SET version = '46';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-45) from mig_template.version;
DELETE FROM mig_template.bam WHERE version = 46 AND status <> 'completed';

    CREATE OR REPLACE FUNCTION mig_template.create_queue(queue_name text, options jsonb)
    RETURNS VOID AS
    $$
    DECLARE
    tablename varchar := CASE WHEN options->>'partition' = 'true'
    THEN 'j' || encode(sha224(queue_name::bytea), 'hex')
    ELSE 'job_common'
    END;
    queue_created_on timestamptz;
    BEGIN

    WITH q as (
    INSERT INTO mig_template.queue (
    name,
    policy,
    retry_limit,
    retry_delay,
    retry_backoff,
    retry_delay_max,
    expire_seconds,
    retention_seconds,
    deletion_seconds,
    warning_queued,
    dead_letter,
    partition,
    table_name,
    heartbeat_seconds,
    notify,
    created_on,
    updated_on
    )
    VALUES (
    queue_name,
    options->>'policy',
    COALESCE((options->>'retryLimit')::int, 2),
    COALESCE((options->>'retryDelay')::int, 0),
    COALESCE((options->>'retryBackoff')::bool, false),
    (options->>'retryDelayMax')::int,
    COALESCE((options->>'expireInSeconds')::int, 900),
    COALESCE((options->>'retentionSeconds')::int, 1209600),
    COALESCE((options->>'deleteAfterSeconds')::int, 604800),
    COALESCE((options->>'warningQueueSize')::int, 0),
    options->>'deadLetter',
    COALESCE((options->>'partition')::bool, false),
    tablename,
    (options->>'heartbeatSeconds')::int,
    COALESCE((options->>'notify')::bool, false),
    mig_template.job_now(),
    mig_template.job_now()
    )
    ON CONFLICT DO NOTHING
    RETURNING created_on
    )
    SELECT created_on into queue_created_on from q;

    IF queue_created_on IS NULL OR options->>'partition' IS DISTINCT FROM 'true' THEN
    RETURN;
    END IF;

    EXECUTE format('CREATE TABLE mig_template.%I (LIKE mig_template.job INCLUDING DEFAULTS)', tablename);

    EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD PRIMARY KEY (name, id)$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT q_fkey FOREIGN KEY (name) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT dlq_fkey FOREIGN KEY (dead_letter) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);

    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i11 ON mig_template.job (name, priority DESC, created_on, start_after) WHERE state < 'active' AND NOT blocked$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i4 ON mig_template.job (name, singleton_on, COALESCE(singleton_key, '')) WHERE state <> 'cancelled' AND singleton_on IS NOT NULL$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i7 ON mig_template.job (name, group_id) WHERE state = 'active' AND group_id IS NOT NULL$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i9 ON mig_template.job (name, id) WHERE blocking AND state = 'completed'$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i12 ON mig_template.job (source_root_id) WHERE source_root_id IS NOT NULL$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i13 ON mig_template.job (name, singleton_key) WHERE state = 'created' AND upsert_by_key$cmd$, tablename);

    IF options->>'policy' = 'short' THEN
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i1 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'created' AND policy = 'short'$cmd$, tablename);
    ELSIF options->>'policy' = 'singleton' THEN
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i2 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'active' AND policy = 'singleton'$cmd$, tablename);
    ELSIF options->>'policy' = 'stately' THEN
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i3 ON mig_template.job (name, state, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'stately'$cmd$, tablename);
    ELSIF options->>'policy' = 'exclusive' THEN
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i6 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'exclusive'$cmd$, tablename);
    ELSIF options->>'policy' = 'key_strict_fifo' THEN
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i8 ON mig_template.job (name, singleton_key) WHERE state IN ('active', 'retry', 'failed') AND policy = 'key_strict_fifo'$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i10 ON mig_template.job (name, singleton_key, state DESC, created_on, id) INCLUDE (start_after) WHERE state < 'active' AND NOT blocked AND policy = 'key_strict_fifo'$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT job_key_strict_fifo_singleton_key_check CHECK (NOT (policy = 'key_strict_fifo' AND singleton_key IS NULL))$cmd$, tablename);
    END IF;

    EXECUTE format('ALTER TABLE mig_template.%I ADD CONSTRAINT cjc CHECK (name=%L)', tablename, queue_name);
    EXECUTE format('ALTER TABLE mig_template.job ATTACH PARTITION mig_template.%I FOR VALUES IN (%L)', tablename, queue_name);
    END;
    $$
    LANGUAGE plpgsql;
  ;
SELECT mig_template.job_table_run($cmd$DROP INDEX IF EXISTS mig_template.job_i17$cmd$);
SELECT mig_template.job_table_run($cmd$DROP INDEX IF EXISTS mig_template.job_i16$cmd$);
SELECT mig_template.job_table_run($cmd$DROP INDEX IF EXISTS mig_template.job_i15$cmd$);
SELECT mig_template.job_table_run($cmd$DROP INDEX IF EXISTS mig_template.job_i14$cmd$);
ALTER TABLE mig_template.queue DROP COLUMN retained_on, DROP COLUMN retained_count;
UPDATE mig_template.version SET version = '45';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-44) from mig_template.version;
DELETE FROM mig_template.bam WHERE version = 45 AND status <> 'completed';

    CREATE OR REPLACE FUNCTION mig_template.create_queue(queue_name text, options jsonb)
    RETURNS VOID AS
    $$
    DECLARE
    tablename varchar := CASE WHEN options->>'partition' = 'true'
    THEN 'j' || encode(sha224(queue_name::bytea), 'hex')
    ELSE 'job_common'
    END;
    queue_created_on timestamptz;
    BEGIN

    WITH q as (
    INSERT INTO mig_template.queue (
    name,
    policy,
    retry_limit,
    retry_delay,
    retry_backoff,
    retry_delay_max,
    expire_seconds,
    retention_seconds,
    deletion_seconds,
    warning_queued,
    dead_letter,
    partition,
    table_name,
    heartbeat_seconds,
    notify,
    created_on,
    updated_on
    )
    VALUES (
    queue_name,
    options->>'policy',
    COALESCE((options->>'retryLimit')::int, 2),
    COALESCE((options->>'retryDelay')::int, 0),
    COALESCE((options->>'retryBackoff')::bool, false),
    (options->>'retryDelayMax')::int,
    COALESCE((options->>'expireInSeconds')::int, 900),
    COALESCE((options->>'retentionSeconds')::int, 1209600),
    COALESCE((options->>'deleteAfterSeconds')::int, 604800),
    COALESCE((options->>'warningQueueSize')::int, 0),
    options->>'deadLetter',
    COALESCE((options->>'partition')::bool, false),
    tablename,
    (options->>'heartbeatSeconds')::int,
    COALESCE((options->>'notify')::bool, false),
    mig_template.job_now(),
    mig_template.job_now()
    )
    ON CONFLICT DO NOTHING
    RETURNING created_on
    )
    SELECT created_on into queue_created_on from q;

    IF queue_created_on IS NULL OR options->>'partition' IS DISTINCT FROM 'true' THEN
    RETURN;
    END IF;

    EXECUTE format('CREATE TABLE mig_template.%I (LIKE mig_template.job INCLUDING DEFAULTS)', tablename);

    EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD PRIMARY KEY (name, id)$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT q_fkey FOREIGN KEY (name) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT dlq_fkey FOREIGN KEY (dead_letter) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);

    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i11 ON mig_template.job (name, priority DESC, created_on, start_after) WHERE state < 'active' AND NOT blocked$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i4 ON mig_template.job (name, singleton_on, COALESCE(singleton_key, '')) WHERE state <> 'cancelled' AND singleton_on IS NOT NULL$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i7 ON mig_template.job (name, group_id) WHERE state = 'active' AND group_id IS NOT NULL$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i9 ON mig_template.job (name, id) WHERE blocking AND state = 'completed'$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i12 ON mig_template.job (source_root_id) WHERE source_root_id IS NOT NULL$cmd$, tablename);

    IF options->>'policy' = 'short' THEN
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i1 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'created' AND policy = 'short'$cmd$, tablename);
    ELSIF options->>'policy' = 'singleton' THEN
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i2 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'active' AND policy = 'singleton'$cmd$, tablename);
    ELSIF options->>'policy' = 'stately' THEN
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i3 ON mig_template.job (name, state, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'stately'$cmd$, tablename);
    ELSIF options->>'policy' = 'exclusive' THEN
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i6 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'exclusive'$cmd$, tablename);
    ELSIF options->>'policy' = 'key_strict_fifo' THEN
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i8 ON mig_template.job (name, singleton_key) WHERE state IN ('active', 'retry', 'failed') AND policy = 'key_strict_fifo'$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i10 ON mig_template.job (name, singleton_key, state DESC, created_on, id) INCLUDE (start_after) WHERE state < 'active' AND NOT blocked AND policy = 'key_strict_fifo'$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT job_key_strict_fifo_singleton_key_check CHECK (NOT (policy = 'key_strict_fifo' AND singleton_key IS NULL))$cmd$, tablename);
    END IF;

    EXECUTE format('ALTER TABLE mig_template.%I ADD CONSTRAINT cjc CHECK (name=%L)', tablename, queue_name);
    EXECUTE format('ALTER TABLE mig_template.job ATTACH PARTITION mig_template.%I FOR VALUES IN (%L)', tablename, queue_name);
    END;
    $$
    LANGUAGE plpgsql;
  ;
SELECT mig_template.job_table_run($cmd$DROP INDEX IF EXISTS mig_template.job_i13$cmd$);
ALTER TABLE mig_template.job DROP COLUMN upsert_by_key;
UPDATE mig_template.version SET version = '44';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-43) from mig_template.version;
DROP TABLE mig_template.instance;
ALTER TABLE mig_template.queue
          DROP COLUMN blocked_count,
          DROP COLUMN wait_bins,
          DROP COLUMN run_bins,
          DROP COLUMN ready_oldest_seconds;
ALTER TABLE mig_template.queue_stats
          DROP COLUMN wait_bins,
          DROP COLUMN run_bins,
          DROP COLUMN ready_oldest_seconds;
ALTER TABLE mig_template.job DROP COLUMN trace_context;
UPDATE mig_template.version SET version = '43';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-42) from mig_template.version;
DELETE FROM mig_template.bam WHERE version = 43 AND status <> 'completed';

    CREATE OR REPLACE FUNCTION mig_template.create_queue(queue_name text, options jsonb)
    RETURNS VOID AS
    $$
    DECLARE
    tablename varchar := CASE WHEN options->>'partition' = 'true'
    THEN 'j' || encode(sha224(queue_name::bytea), 'hex')
    ELSE 'job_common'
    END;
    queue_created_on timestamptz;
    BEGIN

    WITH q as (
    INSERT INTO mig_template.queue (
    name,
    policy,
    retry_limit,
    retry_delay,
    retry_backoff,
    retry_delay_max,
    expire_seconds,
    retention_seconds,
    deletion_seconds,
    warning_queued,
    dead_letter,
    partition,
    table_name,
    heartbeat_seconds,
    notify,
    created_on,
    updated_on
    )
    VALUES (
    queue_name,
    options->>'policy',
    COALESCE((options->>'retryLimit')::int, 2),
    COALESCE((options->>'retryDelay')::int, 0),
    COALESCE((options->>'retryBackoff')::bool, false),
    (options->>'retryDelayMax')::int,
    COALESCE((options->>'expireInSeconds')::int, 900),
    COALESCE((options->>'retentionSeconds')::int, 1209600),
    COALESCE((options->>'deleteAfterSeconds')::int, 604800),
    COALESCE((options->>'warningQueueSize')::int, 0),
    options->>'deadLetter',
    COALESCE((options->>'partition')::bool, false),
    tablename,
    (options->>'heartbeatSeconds')::int,
    COALESCE((options->>'notify')::bool, false),
    mig_template.job_now(),
    mig_template.job_now()
    )
    ON CONFLICT DO NOTHING
    RETURNING created_on
    )
    SELECT created_on into queue_created_on from q;

    IF queue_created_on IS NULL OR options->>'partition' IS DISTINCT FROM 'true' THEN
    RETURN;
    END IF;

    EXECUTE format('CREATE TABLE mig_template.%I (LIKE mig_template.job INCLUDING DEFAULTS)', tablename);

    EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD PRIMARY KEY (name, id)$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT q_fkey FOREIGN KEY (name) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT dlq_fkey FOREIGN KEY (dead_letter) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);

    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i11 ON mig_template.job (name, priority DESC, created_on, start_after) WHERE state < 'active' AND NOT blocked$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i4 ON mig_template.job (name, singleton_on, COALESCE(singleton_key, '')) WHERE state <> 'cancelled' AND singleton_on IS NOT NULL$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i7 ON mig_template.job (name, group_id) WHERE state = 'active' AND group_id IS NOT NULL$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i9 ON mig_template.job (name, id) WHERE blocking AND state = 'completed'$cmd$, tablename);

    IF options->>'policy' = 'short' THEN
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i1 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'created' AND policy = 'short'$cmd$, tablename);
    ELSIF options->>'policy' = 'singleton' THEN
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i2 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'active' AND policy = 'singleton'$cmd$, tablename);
    ELSIF options->>'policy' = 'stately' THEN
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i3 ON mig_template.job (name, state, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'stately'$cmd$, tablename);
    ELSIF options->>'policy' = 'exclusive' THEN
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i6 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'exclusive'$cmd$, tablename);
    ELSIF options->>'policy' = 'key_strict_fifo' THEN
    EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i8 ON mig_template.job (name, singleton_key) WHERE state IN ('active', 'retry', 'failed') AND policy = 'key_strict_fifo'$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i10 ON mig_template.job (name, singleton_key, state DESC, created_on, id) INCLUDE (start_after) WHERE state < 'active' AND NOT blocked AND policy = 'key_strict_fifo'$cmd$, tablename);
    EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT job_key_strict_fifo_singleton_key_check CHECK (NOT (policy = 'key_strict_fifo' AND singleton_key IS NULL))$cmd$, tablename);
    END IF;

    EXECUTE format('ALTER TABLE mig_template.%I ADD CONSTRAINT cjc CHECK (name=%L)', tablename, queue_name);
    EXECUTE format('ALTER TABLE mig_template.job ATTACH PARTITION mig_template.%I FOR VALUES IN (%L)', tablename, queue_name);
    END;
    $$
    LANGUAGE plpgsql;
  ;
SELECT mig_template.job_table_run($cmd$DROP INDEX IF EXISTS mig_template.job_i12$cmd$);
ALTER TABLE mig_template.queue
          DROP COLUMN created_delta,
          DROP COLUMN completed_delta,
          DROP COLUMN failed_delta,
          DROP COLUMN delta_on,
          DROP COLUMN delta_seconds;
ALTER TABLE mig_template.queue_stats
          DROP COLUMN created_delta,
          DROP COLUMN completed_delta,
          DROP COLUMN failed_delta,
          DROP COLUMN delta_seconds,
          DROP COLUMN delta_on;
ALTER TABLE mig_template.job
          DROP COLUMN source_output,
          DROP COLUMN source_root_id;
UPDATE mig_template.version SET version = '42';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-41) from mig_template.version;

    CREATE OR REPLACE FUNCTION mig_template.create_queue(queue_name text, options jsonb)
    RETURNS VOID AS
    $$
    DECLARE
      tablename varchar := CASE WHEN options->>'partition' = 'true'
                            THEN 'j' || encode(sha224(queue_name::bytea), 'hex')
                            ELSE 'job_common'
                            END;
      queue_created_on timestamptz;
    BEGIN

      WITH q as (
        INSERT INTO mig_template.queue (
          name,
          policy,
          retry_limit,
          retry_delay,
          retry_backoff,
          retry_delay_max,
          expire_seconds,
          retention_seconds,
          deletion_seconds,
          warning_queued,
          dead_letter,
          partition,
          table_name,
          heartbeat_seconds,
          notify
        )
        VALUES (
          queue_name,
          options->>'policy',
          COALESCE((options->>'retryLimit')::int, 2),
          COALESCE((options->>'retryDelay')::int, 0),
          COALESCE((options->>'retryBackoff')::bool, false),
          (options->>'retryDelayMax')::int,
          COALESCE((options->>'expireInSeconds')::int, 900),
          COALESCE((options->>'retentionSeconds')::int, 1209600),
          COALESCE((options->>'deleteAfterSeconds')::int, 604800),
          COALESCE((options->>'warningQueueSize')::int, 0),
          options->>'deadLetter',
          COALESCE((options->>'partition')::bool, false),
          tablename,
          (options->>'heartbeatSeconds')::int,
          COALESCE((options->>'notify')::bool, false)
        )
        ON CONFLICT DO NOTHING
        RETURNING created_on
      )
      SELECT created_on into queue_created_on from q;

      IF queue_created_on IS NULL OR options->>'partition' IS DISTINCT FROM 'true' THEN
        RETURN;
      END IF;

      EXECUTE format('CREATE TABLE mig_template.%I (LIKE mig_template.job INCLUDING DEFAULTS)', tablename);

      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD PRIMARY KEY (name, id)$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT q_fkey FOREIGN KEY (name) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT dlq_fkey FOREIGN KEY (dead_letter) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);

      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i11 ON mig_template.job (name, priority DESC, created_on, start_after) WHERE state < 'active' AND NOT blocked$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i4 ON mig_template.job (name, singleton_on, COALESCE(singleton_key, '')) WHERE state <> 'cancelled' AND singleton_on IS NOT NULL$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i7 ON mig_template.job (name, group_id) WHERE state = 'active' AND group_id IS NOT NULL$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i9 ON mig_template.job (name, id) WHERE blocking AND state = 'completed'$cmd$, tablename);

      IF options->>'policy' = 'short' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i1 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'created' AND policy = 'short'$cmd$, tablename);
      ELSIF options->>'policy' = 'singleton' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i2 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'active' AND policy = 'singleton'$cmd$, tablename);
      ELSIF options->>'policy' = 'stately' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i3 ON mig_template.job (name, state, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'stately'$cmd$, tablename);
      ELSIF options->>'policy' = 'exclusive' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i6 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'exclusive'$cmd$, tablename);
      ELSIF options->>'policy' = 'key_strict_fifo' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i8 ON mig_template.job (name, singleton_key) WHERE state IN ('active', 'retry', 'failed') AND policy = 'key_strict_fifo'$cmd$, tablename);
        EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i10 ON mig_template.job (name, singleton_key, state DESC, created_on, id) INCLUDE (start_after) WHERE state < 'active' AND NOT blocked AND policy = 'key_strict_fifo'$cmd$, tablename);
        EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT job_key_strict_fifo_singleton_key_check CHECK (NOT (policy = 'key_strict_fifo' AND singleton_key IS NULL))$cmd$, tablename);
      END IF;

      EXECUTE format('ALTER TABLE mig_template.%I ADD CONSTRAINT cjc CHECK (name=%L)', tablename, queue_name);
      EXECUTE format('ALTER TABLE mig_template.job ATTACH PARTITION mig_template.%I FOR VALUES IN (%L)', tablename, queue_name);
    END;
    $$
    LANGUAGE plpgsql;
  ;
DROP FUNCTION mig_template.job_now();
UPDATE mig_template.version SET version = '41';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-40) from mig_template.version;
ALTER TABLE mig_template.schedule DROP COLUMN kind;
ALTER TABLE mig_template.schedule DROP COLUMN last_job_id;
UPDATE mig_template.version SET version = '40';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-39) from mig_template.version;
DELETE FROM mig_template.bam WHERE version = 40 AND status <> 'completed';

    CREATE OR REPLACE FUNCTION mig_template.create_queue(queue_name text, options jsonb)
    RETURNS VOID AS
    $$
    DECLARE
      tablename varchar := CASE WHEN options->>'partition' = 'true'
                            THEN 'j' || encode(sha224(queue_name::bytea), 'hex')
                            ELSE 'job_common'
                            END;
      queue_created_on timestamptz;
    BEGIN

      WITH q as (
        INSERT INTO mig_template.queue (
          name,
          policy,
          retry_limit,
          retry_delay,
          retry_backoff,
          retry_delay_max,
          expire_seconds,
          retention_seconds,
          deletion_seconds,
          warning_queued,
          dead_letter,
          partition,
          table_name,
          heartbeat_seconds,
          notify
        )
        VALUES (
          queue_name,
          options->>'policy',
          COALESCE((options->>'retryLimit')::int, 2),
          COALESCE((options->>'retryDelay')::int, 0),
          COALESCE((options->>'retryBackoff')::bool, false),
          (options->>'retryDelayMax')::int,
          COALESCE((options->>'expireInSeconds')::int, 900),
          COALESCE((options->>'retentionSeconds')::int, 1209600),
          COALESCE((options->>'deleteAfterSeconds')::int, 604800),
          COALESCE((options->>'warningQueueSize')::int, 0),
          options->>'deadLetter',
          COALESCE((options->>'partition')::bool, false),
          tablename,
          (options->>'heartbeatSeconds')::int,
          COALESCE((options->>'notify')::bool, false)
        )
        ON CONFLICT DO NOTHING
        RETURNING created_on
      )
      SELECT created_on into queue_created_on from q;

      IF queue_created_on IS NULL OR options->>'partition' IS DISTINCT FROM 'true' THEN
        RETURN;
      END IF;

      EXECUTE format('CREATE TABLE mig_template.%I (LIKE mig_template.job INCLUDING DEFAULTS)', tablename);

      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD PRIMARY KEY (name, id)$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT q_fkey FOREIGN KEY (name) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT dlq_fkey FOREIGN KEY (dead_letter) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);

      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i5 ON mig_template.job (name, start_after) WHERE state < 'active' AND NOT blocked$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i4 ON mig_template.job (name, singleton_on, COALESCE(singleton_key, '')) WHERE state <> 'cancelled' AND singleton_on IS NOT NULL$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i7 ON mig_template.job (name, group_id) WHERE state = 'active' AND group_id IS NOT NULL$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i9 ON mig_template.job (name, id) WHERE blocking AND state = 'completed'$cmd$, tablename);

      IF options->>'policy' = 'short' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i1 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'created' AND policy = 'short'$cmd$, tablename);
      ELSIF options->>'policy' = 'singleton' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i2 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'active' AND policy = 'singleton'$cmd$, tablename);
      ELSIF options->>'policy' = 'stately' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i3 ON mig_template.job (name, state, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'stately'$cmd$, tablename);
      ELSIF options->>'policy' = 'exclusive' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i6 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'exclusive'$cmd$, tablename);
      ELSIF options->>'policy' = 'key_strict_fifo' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i8 ON mig_template.job (name, singleton_key) WHERE state IN ('active', 'retry', 'failed') AND policy = 'key_strict_fifo'$cmd$, tablename);
        EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i10 ON mig_template.job (name, singleton_key, state DESC, created_on, id) INCLUDE (start_after) WHERE state < 'active' AND NOT blocked AND policy = 'key_strict_fifo'$cmd$, tablename);
        EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT job_key_strict_fifo_singleton_key_check CHECK (NOT (policy = 'key_strict_fifo' AND singleton_key IS NULL))$cmd$, tablename);
      END IF;

      EXECUTE format('ALTER TABLE mig_template.%I ADD CONSTRAINT cjc CHECK (name=%L)', tablename, queue_name);
      EXECUTE format('ALTER TABLE mig_template.job ATTACH PARTITION mig_template.%I FOR VALUES IN (%L)', tablename, queue_name);
    END;
    $$
    LANGUAGE plpgsql;
  ;
SELECT mig_template.job_table_run($cmd$CREATE INDEX IF NOT EXISTS job_i5 ON mig_template.job (name, start_after) WHERE state < 'active' AND NOT blocked$cmd$);
SELECT mig_template.job_table_run($cmd$DROP INDEX IF EXISTS mig_template.job_i11$cmd$);
ALTER TABLE mig_template.queue DROP COLUMN monitor_claim_on;
ALTER TABLE mig_template.version DROP COLUMN monitor_backoff_on;
UPDATE mig_template.version SET version = '39';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-38) from mig_template.version;
ALTER TABLE mig_template.version DROP COLUMN reindex_on;
UPDATE mig_template.version SET version = '38';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-37) from mig_template.version;
DELETE FROM mig_template.bam WHERE version = 38 AND status <> 'completed';

    CREATE OR REPLACE FUNCTION mig_template.create_queue(queue_name text, options jsonb)
    RETURNS VOID AS
    $$
    DECLARE
      tablename varchar := CASE WHEN options->>'partition' = 'true'
                            THEN 'j' || encode(sha224(queue_name::bytea), 'hex')
                            ELSE 'job_common'
                            END;
      queue_created_on timestamptz;
    BEGIN

      WITH q as (
        INSERT INTO mig_template.queue (
          name,
          policy,
          retry_limit,
          retry_delay,
          retry_backoff,
          retry_delay_max,
          expire_seconds,
          retention_seconds,
          deletion_seconds,
          warning_queued,
          dead_letter,
          partition,
          table_name,
          heartbeat_seconds,
          notify
        )
        VALUES (
          queue_name,
          options->>'policy',
          COALESCE((options->>'retryLimit')::int, 2),
          COALESCE((options->>'retryDelay')::int, 0),
          COALESCE((options->>'retryBackoff')::bool, false),
          (options->>'retryDelayMax')::int,
          COALESCE((options->>'expireInSeconds')::int, 900),
          COALESCE((options->>'retentionSeconds')::int, 1209600),
          COALESCE((options->>'deleteAfterSeconds')::int, 604800),
          COALESCE((options->>'warningQueueSize')::int, 0),
          options->>'deadLetter',
          COALESCE((options->>'partition')::bool, false),
          tablename,
          (options->>'heartbeatSeconds')::int,
          COALESCE((options->>'notify')::bool, false)
        )
        ON CONFLICT DO NOTHING
        RETURNING created_on
      )
      SELECT created_on into queue_created_on from q;

      IF queue_created_on IS NULL OR options->>'partition' IS DISTINCT FROM 'true' THEN
        RETURN;
      END IF;

      EXECUTE format('CREATE TABLE mig_template.%I (LIKE mig_template.job INCLUDING DEFAULTS)', tablename);

      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD PRIMARY KEY (name, id)$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT q_fkey FOREIGN KEY (name) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT dlq_fkey FOREIGN KEY (dead_letter) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);

      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i5 ON mig_template.job (name, start_after) WHERE state < 'active' AND NOT blocked$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i4 ON mig_template.job (name, singleton_on, COALESCE(singleton_key, '')) WHERE state <> 'cancelled' AND singleton_on IS NOT NULL$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i7 ON mig_template.job (name, group_id) WHERE state = 'active' AND group_id IS NOT NULL$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i9 ON mig_template.job (name, id) WHERE blocking AND state = 'completed'$cmd$, tablename);

      IF options->>'policy' = 'short' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i1 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'created' AND policy = 'short'$cmd$, tablename);
      ELSIF options->>'policy' = 'singleton' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i2 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'active' AND policy = 'singleton'$cmd$, tablename);
      ELSIF options->>'policy' = 'stately' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i3 ON mig_template.job (name, state, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'stately'$cmd$, tablename);
      ELSIF options->>'policy' = 'exclusive' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i6 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'exclusive'$cmd$, tablename);
      ELSIF options->>'policy' = 'key_strict_fifo' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i8 ON mig_template.job (name, singleton_key) WHERE state IN ('active', 'retry', 'failed') AND policy = 'key_strict_fifo'$cmd$, tablename);
        EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT job_key_strict_fifo_singleton_key_check CHECK (NOT (policy = 'key_strict_fifo' AND singleton_key IS NULL))$cmd$, tablename);
      END IF;

      EXECUTE format('ALTER TABLE mig_template.%I ADD CONSTRAINT cjc CHECK (name=%L)', tablename, queue_name);
      EXECUTE format('ALTER TABLE mig_template.job ATTACH PARTITION mig_template.%I FOR VALUES IN (%L)', tablename, queue_name);
    END;
    $$
    LANGUAGE plpgsql;
  ;
SELECT mig_template.job_table_run($cmd$DROP INDEX IF EXISTS mig_template.job_i10$cmd$);
UPDATE mig_template.version SET version = '37';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-36) from mig_template.version;

    CREATE OR REPLACE FUNCTION mig_template.job_table_format(command text, table_name text)
    RETURNS text AS
    $$
      SELECT format(
        replace(
          replace(command, '.job', '.%1$I'),
          'job_i', '%1$s_i'
        ),
        table_name
      );
    $$
    LANGUAGE sql IMMUTABLE;
  ;
UPDATE mig_template.version SET version = '36';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-35) from mig_template.version;
UPDATE mig_template.version SET version = '35';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-34) from mig_template.version;
ALTER TABLE mig_template.queue DROP COLUMN ready_history;
DROP TABLE IF EXISTS mig_template.queue_stats;
UPDATE mig_template.version SET version = '34';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-33) from mig_template.version;
ALTER TABLE mig_template.job DROP COLUMN source_name;
ALTER TABLE mig_template.job DROP COLUMN source_id;
ALTER TABLE mig_template.job DROP COLUMN source_created_on;
ALTER TABLE mig_template.job DROP COLUMN source_retry_count;
UPDATE mig_template.version SET version = '33';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-32) from mig_template.version;
DELETE FROM mig_template.bam WHERE version = 33 AND status <> 'completed';

    CREATE OR REPLACE FUNCTION mig_template.create_queue(queue_name text, options jsonb)
    RETURNS VOID AS
    $$
    DECLARE
      tablename varchar := CASE WHEN options->>'partition' = 'true'
                            THEN 'j' || encode(sha224(queue_name::bytea), 'hex')
                            ELSE 'job_common'
                            END;
      queue_created_on timestamptz;
    BEGIN

      WITH q as (
        INSERT INTO mig_template.queue (
          name,
          policy,
          retry_limit,
          retry_delay,
          retry_backoff,
          retry_delay_max,
          expire_seconds,
          retention_seconds,
          deletion_seconds,
          warning_queued,
          dead_letter,
          partition,
          table_name,
          heartbeat_seconds,
          notify
        )
        VALUES (
          queue_name,
          options->>'policy',
          COALESCE((options->>'retryLimit')::int, 2),
          COALESCE((options->>'retryDelay')::int, 0),
          COALESCE((options->>'retryBackoff')::bool, false),
          (options->>'retryDelayMax')::int,
          COALESCE((options->>'expireInSeconds')::int, 900),
          COALESCE((options->>'retentionSeconds')::int, 1209600),
          COALESCE((options->>'deleteAfterSeconds')::int, 604800),
          COALESCE((options->>'warningQueueSize')::int, 0),
          options->>'deadLetter',
          COALESCE((options->>'partition')::bool, false),
          tablename,
          (options->>'heartbeatSeconds')::int,
          COALESCE((options->>'notify')::bool, false)
        )
        ON CONFLICT DO NOTHING
        RETURNING created_on
      )
      SELECT created_on into queue_created_on from q;

      IF queue_created_on IS NULL OR options->>'partition' IS DISTINCT FROM 'true' THEN
        RETURN;
      END IF;

      EXECUTE format('CREATE TABLE mig_template.%I (LIKE mig_template.job INCLUDING DEFAULTS)', tablename);

      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD PRIMARY KEY (name, id)$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT q_fkey FOREIGN KEY (name) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT dlq_fkey FOREIGN KEY (dead_letter) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);

      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i5 ON mig_template.job (name, start_after) INCLUDE (priority, created_on, id) WHERE state < 'active' AND NOT blocked$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i4 ON mig_template.job (name, singleton_on, COALESCE(singleton_key, '')) WHERE state <> 'cancelled' AND singleton_on IS NOT NULL$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i7 ON mig_template.job (name, group_id) WHERE state = 'active' AND group_id IS NOT NULL$cmd$, tablename);

      IF options->>'policy' = 'short' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i1 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'created' AND policy = 'short'$cmd$, tablename);
      ELSIF options->>'policy' = 'singleton' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i2 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'active' AND policy = 'singleton'$cmd$, tablename);
      ELSIF options->>'policy' = 'stately' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i3 ON mig_template.job (name, state, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'stately'$cmd$, tablename);
      ELSIF options->>'policy' = 'exclusive' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i6 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'exclusive'$cmd$, tablename);
      ELSIF options->>'policy' = 'key_strict_fifo' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i8 ON mig_template.job (name, singleton_key) WHERE state IN ('active', 'retry', 'failed') AND policy = 'key_strict_fifo'$cmd$, tablename);
        EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT job_key_strict_fifo_singleton_key_check CHECK (NOT (policy = 'key_strict_fifo' AND singleton_key IS NULL))$cmd$, tablename);
      END IF;

      EXECUTE format('ALTER TABLE mig_template.%I ADD CONSTRAINT cjc CHECK (name=%L)', tablename, queue_name);
      EXECUTE format('ALTER TABLE mig_template.job ATTACH PARTITION mig_template.%I FOR VALUES IN (%L)', tablename, queue_name);
    END;
    $$
    LANGUAGE plpgsql;
  ;
SELECT mig_template.job_table_run($cmd$DROP INDEX IF EXISTS mig_template.job_i5$cmd$);
SELECT mig_template.job_table_run($cmd$CREATE INDEX job_i5 ON mig_template.job (name, start_after) INCLUDE (priority, created_on, id) WHERE state < 'active' AND NOT blocked$cmd$);
SELECT mig_template.job_table_run($cmd$DROP INDEX IF EXISTS mig_template.job_i9$cmd$);
ALTER TABLE mig_template.version DROP COLUMN flow_on;
UPDATE mig_template.version SET version = '32';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-31) from mig_template.version;
ALTER TABLE mig_template.queue DROP COLUMN ready_count;
ALTER TABLE mig_template.queue DROP COLUMN failed_count;

    CREATE OR REPLACE FUNCTION mig_template.create_queue(queue_name text, options jsonb)
    RETURNS VOID AS
    $$
    DECLARE
      tablename varchar := CASE WHEN options->>'partition' = 'true'
                            THEN 'j' || encode(sha224(queue_name::bytea), 'hex')
                            ELSE 'job_common'
                            END;
      queue_created_on timestamptz;
    BEGIN

      WITH q as (
        INSERT INTO mig_template.queue (
          name,
          policy,
          retry_limit,
          retry_delay,
          retry_backoff,
          retry_delay_max,
          expire_seconds,
          retention_seconds,
          deletion_seconds,
          warning_queued,
          dead_letter,
          partition,
          table_name,
          heartbeat_seconds
        )
        VALUES (
          queue_name,
          options->>'policy',
          COALESCE((options->>'retryLimit')::int, 2),
          COALESCE((options->>'retryDelay')::int, 0),
          COALESCE((options->>'retryBackoff')::bool, false),
          (options->>'retryDelayMax')::int,
          COALESCE((options->>'expireInSeconds')::int, 900),
          COALESCE((options->>'retentionSeconds')::int, 1209600),
          COALESCE((options->>'deleteAfterSeconds')::int, 604800),
          COALESCE((options->>'warningQueueSize')::int, 0),
          options->>'deadLetter',
          COALESCE((options->>'partition')::bool, false),
          tablename,
          (options->>'heartbeatSeconds')::int
        )
        ON CONFLICT DO NOTHING
        RETURNING created_on
      )
      SELECT created_on into queue_created_on from q;

      IF queue_created_on IS NULL OR options->>'partition' IS DISTINCT FROM 'true' THEN
        RETURN;
      END IF;

      EXECUTE format('CREATE TABLE mig_template.%I (LIKE mig_template.job INCLUDING DEFAULTS)', tablename);

      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD PRIMARY KEY (name, id)$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT q_fkey FOREIGN KEY (name) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT dlq_fkey FOREIGN KEY (dead_letter) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);

      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i5 ON mig_template.job (name, start_after) INCLUDE (priority, created_on, id) WHERE state < 'active' AND NOT blocked$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i4 ON mig_template.job (name, singleton_on, COALESCE(singleton_key, '')) WHERE state <> 'cancelled' AND singleton_on IS NOT NULL$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i7 ON mig_template.job (name, group_id) WHERE state = 'active' AND group_id IS NOT NULL$cmd$, tablename);

      IF options->>'policy' = 'short' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i1 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'created' AND policy = 'short'$cmd$, tablename);
      ELSIF options->>'policy' = 'singleton' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i2 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'active' AND policy = 'singleton'$cmd$, tablename);
      ELSIF options->>'policy' = 'stately' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i3 ON mig_template.job (name, state, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'stately'$cmd$, tablename);
      ELSIF options->>'policy' = 'exclusive' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i6 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'exclusive'$cmd$, tablename);
      ELSIF options->>'policy' = 'key_strict_fifo' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i8 ON mig_template.job (name, singleton_key) WHERE state IN ('active', 'retry', 'failed') AND policy = 'key_strict_fifo'$cmd$, tablename);
        EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT job_key_strict_fifo_singleton_key_check CHECK (NOT (policy = 'key_strict_fifo' AND singleton_key IS NULL))$cmd$, tablename);
      END IF;

      EXECUTE format('ALTER TABLE mig_template.%I ADD CONSTRAINT cjc CHECK (name=%L)', tablename, queue_name);
      EXECUTE format('ALTER TABLE mig_template.job ATTACH PARTITION mig_template.%I FOR VALUES IN (%L)', tablename, queue_name);
    END;
    $$
    LANGUAGE plpgsql;
  ;
ALTER TABLE mig_template.queue DROP COLUMN notify;
UPDATE mig_template.version SET version = '31';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-30) from mig_template.version;
DROP INDEX IF EXISTS mig_template.job_dep_parent_idx;
DROP TABLE IF EXISTS mig_template.job_dependency;

    CREATE OR REPLACE FUNCTION mig_template.create_queue(queue_name text, options jsonb)
    RETURNS VOID AS
    $$
    DECLARE
      tablename varchar := CASE WHEN options->>'partition' = 'true'
                            THEN 'j' || encode(sha224(queue_name::bytea), 'hex')
                            ELSE 'job_common'
                            END;
      queue_created_on timestamptz;
    BEGIN

      WITH q as (
        INSERT INTO mig_template.queue (
          name,
          policy,
          retry_limit,
          retry_delay,
          retry_backoff,
          retry_delay_max,
          expire_seconds,
          retention_seconds,
          deletion_seconds,
          warning_queued,
          dead_letter,
          partition,
          table_name,
          heartbeat_seconds
        )
        VALUES (
          queue_name,
          options->>'policy',
          COALESCE((options->>'retryLimit')::int, 2),
          COALESCE((options->>'retryDelay')::int, 0),
          COALESCE((options->>'retryBackoff')::bool, false),
          (options->>'retryDelayMax')::int,
          COALESCE((options->>'expireInSeconds')::int, 900),
          COALESCE((options->>'retentionSeconds')::int, 1209600),
          COALESCE((options->>'deleteAfterSeconds')::int, 604800),
          COALESCE((options->>'warningQueueSize')::int, 0),
          options->>'deadLetter',
          COALESCE((options->>'partition')::bool, false),
          tablename,
          (options->>'heartbeatSeconds')::int
        )
        ON CONFLICT DO NOTHING
        RETURNING created_on
      )
      SELECT created_on into queue_created_on from q;

      IF queue_created_on IS NULL OR options->>'partition' IS DISTINCT FROM 'true' THEN
        RETURN;
      END IF;

      EXECUTE format('CREATE TABLE mig_template.%I (LIKE mig_template.job INCLUDING DEFAULTS)', tablename);

      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD PRIMARY KEY (name, id)$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT q_fkey FOREIGN KEY (name) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT dlq_fkey FOREIGN KEY (dead_letter) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);

      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i5 ON mig_template.job (name, start_after) INCLUDE (priority, created_on, id) WHERE state < 'active'$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i4 ON mig_template.job (name, singleton_on, COALESCE(singleton_key, '')) WHERE state <> 'cancelled' AND singleton_on IS NOT NULL$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i7 ON mig_template.job (name, group_id) WHERE state = 'active' AND group_id IS NOT NULL$cmd$, tablename);

      IF options->>'policy' = 'short' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i1 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'created' AND policy = 'short'$cmd$, tablename);
      ELSIF options->>'policy' = 'singleton' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i2 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'active' AND policy = 'singleton'$cmd$, tablename);
      ELSIF options->>'policy' = 'stately' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i3 ON mig_template.job (name, state, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'stately'$cmd$, tablename);
      ELSIF options->>'policy' = 'exclusive' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i6 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'exclusive'$cmd$, tablename);
      ELSIF options->>'policy' = 'key_strict_fifo' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i8 ON mig_template.job (name, singleton_key) WHERE state IN ('active', 'retry', 'failed') AND policy = 'key_strict_fifo'$cmd$, tablename);
        EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT job_key_strict_fifo_singleton_key_check CHECK (NOT (policy = 'key_strict_fifo' AND singleton_key IS NULL))$cmd$, tablename);
      END IF;

      EXECUTE format('ALTER TABLE mig_template.%I ADD CONSTRAINT cjc CHECK (name=%L)', tablename, queue_name);
      EXECUTE format('ALTER TABLE mig_template.job ATTACH PARTITION mig_template.%I FOR VALUES IN (%L)', tablename, queue_name);
    END;
    $$
    LANGUAGE plpgsql;
  ;
SELECT mig_template.job_table_run($cmd$DROP INDEX IF EXISTS mig_template.job_i5$cmd$);
SELECT mig_template.job_table_run($cmd$CREATE INDEX job_i5 ON mig_template.job (name, start_after) INCLUDE (priority, created_on, id) WHERE state < 'active'$cmd$);
ALTER TABLE mig_template.job DROP COLUMN pending_dependencies;
ALTER TABLE mig_template.job DROP COLUMN blocking;
ALTER TABLE mig_template.job DROP COLUMN blocked;
UPDATE mig_template.version SET version = '30';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-29) from mig_template.version;

    CREATE OR REPLACE FUNCTION mig_template.create_queue(queue_name text, options jsonb)
    RETURNS VOID AS
    $$
    DECLARE
      tablename varchar := CASE WHEN options->>'partition' = 'true'
                            THEN 'j' || encode(sha224(queue_name::bytea), 'hex')
                            ELSE 'job_common'
                            END;
      queue_created_on timestamptz;
    BEGIN

      WITH q as (
        INSERT INTO mig_template.queue (
          name,
          policy,
          retry_limit,
          retry_delay,
          retry_backoff,
          retry_delay_max,
          expire_seconds,
          retention_seconds,
          deletion_seconds,
          warning_queued,
          dead_letter,
          partition,
          table_name
        )
        VALUES (
          queue_name,
          options->>'policy',
          COALESCE((options->>'retryLimit')::int, 2),
          COALESCE((options->>'retryDelay')::int, 0),
          COALESCE((options->>'retryBackoff')::bool, false),
          (options->>'retryDelayMax')::int,
          COALESCE((options->>'expireInSeconds')::int, 900),
          COALESCE((options->>'retentionSeconds')::int, 1209600),
          COALESCE((options->>'deleteAfterSeconds')::int, 604800),
          COALESCE((options->>'warningQueueSize')::int, 0),
          options->>'deadLetter',
          COALESCE((options->>'partition')::bool, false),
          tablename
        )
        ON CONFLICT DO NOTHING
        RETURNING created_on
      )
      SELECT created_on into queue_created_on from q;

      IF queue_created_on IS NULL OR options->>'partition' IS DISTINCT FROM 'true' THEN
        RETURN;
      END IF;

      EXECUTE format('CREATE TABLE mig_template.%I (LIKE mig_template.job INCLUDING DEFAULTS)', tablename);

      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD PRIMARY KEY (name, id)$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT q_fkey FOREIGN KEY (name) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT dlq_fkey FOREIGN KEY (dead_letter) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);

      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i5 ON mig_template.job (name, start_after) INCLUDE (priority, created_on, id) WHERE state < 'active'$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i4 ON mig_template.job (name, singleton_on, COALESCE(singleton_key, '')) WHERE state <> 'cancelled' AND singleton_on IS NOT NULL$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i7 ON mig_template.job (name, group_id) WHERE state = 'active' AND group_id IS NOT NULL$cmd$, tablename);

      IF options->>'policy' = 'short' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i1 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'created' AND policy = 'short'$cmd$, tablename);
      ELSIF options->>'policy' = 'singleton' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i2 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'active' AND policy = 'singleton'$cmd$, tablename);
      ELSIF options->>'policy' = 'stately' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i3 ON mig_template.job (name, state, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'stately'$cmd$, tablename);
      ELSIF options->>'policy' = 'exclusive' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i6 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'exclusive'$cmd$, tablename);
      ELSIF options->>'policy' = 'key_strict_fifo' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i8 ON mig_template.job (name, singleton_key) WHERE state IN ('active', 'retry', 'failed') AND policy = 'key_strict_fifo'$cmd$, tablename);
        EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT job_key_strict_fifo_singleton_key_check CHECK (NOT (policy = 'key_strict_fifo' AND singleton_key IS NULL))$cmd$, tablename);
      END IF;

      EXECUTE format('ALTER TABLE mig_template.%I ADD CONSTRAINT cjc CHECK (name=%L)', tablename, queue_name);
      EXECUTE format('ALTER TABLE mig_template.job ATTACH PARTITION mig_template.%I FOR VALUES IN (%L)', tablename, queue_name);
    END;
    $$
    LANGUAGE plpgsql;
  ;
ALTER TABLE mig_template.queue DROP COLUMN heartbeat_seconds;
ALTER TABLE mig_template.job DROP COLUMN heartbeat_seconds;
ALTER TABLE mig_template.job DROP COLUMN heartbeat_on;
UPDATE mig_template.version SET version = '29';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-28) from mig_template.version;
DROP INDEX mig_template.warning_i1;
DROP TABLE mig_template.warning;
UPDATE mig_template.version SET version = '28';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-27) from mig_template.version;
DELETE FROM mig_template.bam WHERE version = 28 AND status <> 'completed';
SELECT mig_template.job_table_run('DROP INDEX IF EXISTS mig_template.job_i8');
SELECT mig_template.job_table_run('ALTER TABLE mig_template.job DROP CONSTRAINT IF EXISTS job_key_strict_fifo_singleton_key_check');

    CREATE OR REPLACE FUNCTION mig_template.create_queue(queue_name text, options jsonb)
    RETURNS VOID AS
    $$
    DECLARE
      tablename varchar := CASE WHEN options->>'partition' = 'true'
                            THEN 'j' || encode(sha224(queue_name::bytea), 'hex')
                            ELSE 'job_common'
                            END;
      queue_created_on timestamptz;
    BEGIN

      WITH q as (
        INSERT INTO mig_template.queue (
          name,
          policy,
          retry_limit,
          retry_delay,
          retry_backoff,
          retry_delay_max,
          expire_seconds,
          retention_seconds,
          deletion_seconds,
          warning_queued,
          dead_letter,
          partition,
          table_name
        )
        VALUES (
          queue_name,
          options->>'policy',
          COALESCE((options->>'retryLimit')::int, 2),
          COALESCE((options->>'retryDelay')::int, 0),
          COALESCE((options->>'retryBackoff')::bool, false),
          (options->>'retryDelayMax')::int,
          COALESCE((options->>'expireInSeconds')::int, 900),
          COALESCE((options->>'retentionSeconds')::int, 1209600),
          COALESCE((options->>'deleteAfterSeconds')::int, 604800),
          COALESCE((options->>'warningQueueSize')::int, 0),
          options->>'deadLetter',
          COALESCE((options->>'partition')::bool, false),
          tablename
        )
        ON CONFLICT DO NOTHING
        RETURNING created_on
      )
      SELECT created_on into queue_created_on from q;

      IF queue_created_on IS NULL OR options->>'partition' IS DISTINCT FROM 'true' THEN
        RETURN;
      END IF;

      EXECUTE format('CREATE TABLE mig_template.%I (LIKE mig_template.job INCLUDING DEFAULTS)', tablename);

      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD PRIMARY KEY (name, id)$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT q_fkey FOREIGN KEY (name) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$ALTER TABLE mig_template.job ADD CONSTRAINT dlq_fkey FOREIGN KEY (dead_letter) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED$cmd$, tablename);

      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i5 ON mig_template.job (name, start_after) INCLUDE (priority, created_on, id) WHERE state < 'active'$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i4 ON mig_template.job (name, singleton_on, COALESCE(singleton_key, '')) WHERE state <> 'cancelled' AND singleton_on IS NOT NULL$cmd$, tablename);
      EXECUTE mig_template.job_table_format($cmd$CREATE INDEX job_i7 ON mig_template.job (name, group_id) WHERE state = 'active' AND group_id IS NOT NULL$cmd$, tablename);

      IF options->>'policy' = 'short' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i1 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'created' AND policy = 'short'$cmd$, tablename);
      ELSIF options->>'policy' = 'singleton' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i2 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state = 'active' AND policy = 'singleton'$cmd$, tablename);
      ELSIF options->>'policy' = 'stately' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i3 ON mig_template.job (name, state, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'stately'$cmd$, tablename);
      ELSIF options->>'policy' = 'exclusive' THEN
        EXECUTE mig_template.job_table_format($cmd$CREATE UNIQUE INDEX job_i6 ON mig_template.job (name, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'exclusive'$cmd$, tablename);
      END IF;

      EXECUTE format('ALTER TABLE mig_template.%I ADD CONSTRAINT cjc CHECK (name=%L)', tablename, queue_name);
      EXECUTE format('ALTER TABLE mig_template.job ATTACH PARTITION mig_template.%I FOR VALUES IN (%L)', tablename, queue_name);
    END;
    $$
    LANGUAGE plpgsql;
  ;
UPDATE mig_template.version SET version = '27';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-26) from mig_template.version;
DELETE FROM mig_template.bam WHERE version = 27 AND status <> 'completed';
ALTER INDEX mig_template.job_common_i6 RENAME TO job_i6;
ALTER INDEX mig_template.job_common_i5 RENAME TO job_i5;
ALTER INDEX mig_template.job_common_i4 RENAME TO job_i4;
ALTER INDEX mig_template.job_common_i3 RENAME TO job_i3;
ALTER INDEX mig_template.job_common_i2 RENAME TO job_i2;
ALTER INDEX mig_template.job_common_i1 RENAME TO job_i1;
SELECT mig_template.job_table_run('DROP INDEX IF EXISTS mig_template.job_i7');

    CREATE OR REPLACE FUNCTION mig_template.create_queue(queue_name text, options jsonb)
    RETURNS VOID AS
    $$
    DECLARE
      tablename varchar := CASE WHEN options->>'partition' = 'true'
                            THEN 'j' || encode(sha224(queue_name::bytea), 'hex')
                            ELSE 'job_common'
                            END;
      queue_created_on timestamptz;
    BEGIN

      WITH q as (
        INSERT INTO mig_template.queue (
          name,
          policy,
          retry_limit,
          retry_delay,
          retry_backoff,
          retry_delay_max,
          expire_seconds,
          retention_seconds,
          deletion_seconds,
          warning_queued,
          dead_letter,
          partition,
          table_name
        )
        VALUES (
          queue_name,
          options->>'policy',
          COALESCE((options->>'retryLimit')::int, 2),
          COALESCE((options->>'retryDelay')::int, 0),
          COALESCE((options->>'retryBackoff')::bool, false),
          (options->>'retryDelayMax')::int,
          COALESCE((options->>'expireInSeconds')::int, 900),
          COALESCE((options->>'retentionSeconds')::int, 1209600),
          COALESCE((options->>'deleteAfterSeconds')::int, 604800),
          COALESCE((options->>'warningQueueSize')::int, 0),
          options->>'deadLetter',
          COALESCE((options->>'partition')::bool, false),
          tablename
        )
        ON CONFLICT DO NOTHING
        RETURNING created_on
      )
      SELECT created_on into queue_created_on from q;

      IF queue_created_on IS NULL OR options->>'partition' IS DISTINCT FROM 'true' THEN
        RETURN;
      END IF;

      EXECUTE format('CREATE TABLE mig_template.%I (LIKE mig_template.job INCLUDING DEFAULTS)', tablename);

      EXECUTE format('ALTER TABLE mig_template.%1$I ADD PRIMARY KEY (name, id)', tablename);
      EXECUTE format('ALTER TABLE mig_template.%1$I ADD CONSTRAINT q_fkey FOREIGN KEY (name) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED', tablename);
      EXECUTE format('ALTER TABLE mig_template.%1$I ADD CONSTRAINT dlq_fkey FOREIGN KEY (dead_letter) REFERENCES mig_template.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED', tablename);

      EXECUTE format('CREATE INDEX %1$s_i5 ON mig_template.%1$I (name, start_after) INCLUDE (priority, created_on, id) WHERE state < ''active''', tablename);
      EXECUTE format('CREATE UNIQUE INDEX %1$s_i4 ON mig_template.%1$I (name, singleton_on, COALESCE(singleton_key, '''')) WHERE state <> ''cancelled'' AND singleton_on IS NOT NULL', tablename);

      IF options->>'policy' = 'short' THEN
        EXECUTE format('CREATE UNIQUE INDEX %1$s_i1 ON mig_template.%1$I (name, COALESCE(singleton_key, '''')) WHERE state = ''created'' AND policy = ''short''', tablename);
      ELSIF options->>'policy' = 'singleton' THEN
        EXECUTE format('CREATE UNIQUE INDEX %1$s_i2 ON mig_template.%1$I (name, COALESCE(singleton_key, '''')) WHERE state = ''active'' AND policy = ''singleton''', tablename);
      ELSIF options->>'policy' = 'stately' THEN
        EXECUTE format('CREATE UNIQUE INDEX %1$s_i3 ON mig_template.%1$I (name, state, COALESCE(singleton_key, '''')) WHERE state <= ''active'' AND policy = ''stately''', tablename);
      ELSIF options->>'policy' = 'exclusive' THEN
        EXECUTE format('CREATE UNIQUE INDEX %1$s_i6 ON mig_template.%1$I (name, COALESCE(singleton_key, '''')) WHERE state <= ''active'' AND policy = ''exclusive''', tablename);
      END IF;

      EXECUTE format('ALTER TABLE mig_template.%I ADD CONSTRAINT cjc CHECK (name=%L)', tablename, queue_name);
      EXECUTE format('ALTER TABLE mig_template.job ATTACH PARTITION mig_template.%I FOR VALUES IN (%L)', tablename, queue_name);
    END;
    $$
    LANGUAGE plpgsql;
  ;
DROP FUNCTION mig_template.job_table_run(text, text, text);
DROP FUNCTION mig_template.job_table_run_async(text, int, text, text, text);
DROP FUNCTION mig_template.job_table_format(text, text);
DROP TABLE mig_template.bam;
ALTER TABLE mig_template.version DROP COLUMN bam_on;
ALTER TABLE mig_template.job DROP COLUMN group_tier;
ALTER TABLE mig_template.job DROP COLUMN group_id;
UPDATE mig_template.version SET version = '26';
    COMMIT;
  ;

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-25) from mig_template.version;
DROP INDEX mig_template.job_i6;
UPDATE mig_template.version SET version = '25';
    COMMIT;
  ;

-- @@ rollback 49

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
-- @@ rollback 48

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-47) from mig_template.version;
ALTER TABLE mig_template.queue DROP COLUMN paused_on;
UPDATE mig_template.version SET version = '47';
    COMMIT;
  ;
-- @@ rollback 47

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-46) from mig_template.version;
ALTER TABLE mig_template.schedule DROP COLUMN sent_on;
UPDATE mig_template.version SET version = '46';
    COMMIT;
  ;
-- @@ rollback 46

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
-- @@ rollback 45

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
-- @@ rollback 44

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
-- @@ rollback 43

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
-- @@ rollback 42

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
-- @@ rollback 41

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
-- @@ rollback 40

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
-- @@ rollback 39

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-38) from mig_template.version;
ALTER TABLE mig_template.version DROP COLUMN reindex_on;
UPDATE mig_template.version SET version = '38';
    COMMIT;
  ;
-- @@ rollback 38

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
-- @@ rollback 37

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
-- @@ rollback 36

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-35) from mig_template.version;
UPDATE mig_template.version SET version = '35';
    COMMIT;
  ;
-- @@ rollback 35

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
-- @@ rollback 34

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
-- @@ rollback 33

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
-- @@ rollback 32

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
-- @@ rollback 31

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
-- @@ rollback 30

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
-- @@ rollback 29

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
-- @@ rollback 28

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
-- @@ rollback 27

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
-- @@ rollback 26

    BEGIN;
    SET LOCAL lock_timeout = 30000;
    SET LOCAL idle_in_transaction_session_timeout = 30000;
    SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.mig_template')::bytea), 'hex'))::bit(64)::bigint);
SELECT version::int/(version::int-25) from mig_template.version;
DROP INDEX mig_template.job_i6;
UPDATE mig_template.version SET version = '25';
    COMMIT;
  ;

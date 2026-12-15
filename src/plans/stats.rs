use std::f64::consts::LN_2;

use super::{
    sql::{ACTIVE, COMPLETED, FAILED, literal},
    supervise::DELTA_LAG_SECONDS,
};
use crate::domain::{
    LATENCY_FLOOR_SECONDS, LATENCY_MIN_SECONDS, LATENCY_SLOTS, SchemaName, StatsAggregate,
    StatsBucket,
};

/// Advisory lock key of the snapshot insert.
pub(crate) const QUEUE_STATS_INSERT_LOCK: &str = "queue-stats-insert";
/// A counting window older than this restarts instead of covering the whole gap.
const DELTA_RESET_MAX_SECONDS: u64 = 2 * 60 * 60;
/// Days of queue_stats partitions created ahead, today included.
const PARTITIONS_AHEAD: u32 = 2;

/// What a counting statement writes and returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StatsPass {
    /// The monitor's pass: counts, readiness history, and releases the monitor claim.
    Monitor,
    /// The monitor's pass, also counting throughput and latency since the previous one. A window
    /// longer than `reset_seconds` restarts.
    Throughput { reset_seconds: u64 },
    /// A read that found the cache stale: counts only, returning the fresh reading.
    Refresh,
}

impl StatsPass {
    /// The throughput pass for a supervisor whose passes are `pass_seconds` apart.
    pub(crate) fn throughput(pass_seconds: u64) -> Self {
        StatsPass::Throughput {
            reset_seconds: DELTA_RESET_MAX_SECONDS.max(pass_seconds * 2),
        }
    }
}

/// End of the window a pass counts: completions younger than the lag wait for the next pass.
fn window_end(schema: &SchemaName) -> String {
    format!("({schema}.job_now() - interval '{DELTA_LAG_SECONDS} seconds')")
}

/// The histogram slot of a duration in seconds: one under the minimum, √2-wide log bins, and
/// one open-ended.
fn latency_slot(seconds: &str) -> String {
    let base = LATENCY_MIN_SECONDS.ln();
    let width = LN_2 / 2.0;
    let last = LATENCY_SLOTS - 1;
    format!(
        "LEAST(GREATEST(floor((ln(GREATEST(({seconds})::float8, {LATENCY_FLOOR_SECONDS:?}::float8)) - ({base:?})::float8) / {width:?}::float8)::int + 1, 0), {last})"
    )
}

/// A histogram of every slot, zero where no job landed, from an array of slots.
fn histogram(slots: &str) -> String {
    let last = LATENCY_SLOTS - 1;
    format!(
        "(SELECT array_agg((SELECT count(*) FROM unnest({slots}) AS u(v) WHERE u.v = s.slot)::int ORDER BY s.slot)
          FROM generate_series(0, {last}) AS s(slot))"
    )
}

/// Lateral join, on `n.name`, counting what happened in the window since the queue's previous
/// throughput pass: jobs created, completed and failed, wait and run histograms of the jobs that
/// finished, and the age of the oldest ready job.
pub(crate) fn throughput_join(schema: &SchemaName, table: &str, reset_seconds: u64) -> String {
    let end = window_end(schema);
    let wait_slot =
        latency_slot("date_part('epoch', j.started_on - GREATEST(j.created_on, j.start_after))");
    let run_slot = latency_slot("date_part('epoch', j.completed_on - j.started_on)");
    let waits = histogram("done.waits");
    let runs = histogram("done.runs");
    format!(
        "LEFT JOIN LATERAL (
        SELECT w.w_start, w.w_end,
          (SELECT count(*)::int FROM {schema}.{table} j
            WHERE j.name = n.name AND j.created_on >= w.w_start AND j.created_on < w.w_end) AS created_delta,
          done.completed_delta,
          done.failed_delta,
          {waits} AS wait_bins,
          {runs} AS run_bins,
          (SELECT round(extract(epoch FROM ({schema}.job_now() - min(GREATEST(j.created_on, j.start_after)))))::int
            FROM {schema}.{table} j
            WHERE j.name = n.name AND j.state < {ACTIVE} AND NOT j.blocked AND j.start_after <= {schema}.job_now()
          ) AS ready_oldest_seconds
        FROM (
          SELECT CASE WHEN qw.delta_on > {end} - interval '{reset_seconds} seconds' THEN qw.delta_on END AS w_start,
            {end} AS w_end
          FROM {schema}.queue qw
          WHERE qw.name = n.name
        ) w
        LEFT JOIN LATERAL (
          SELECT
            (count(*) FILTER (WHERE j.state = {COMPLETED}))::int AS completed_delta,
            (count(*) FILTER (WHERE j.state = {FAILED}))::int AS failed_delta,
            array_agg({wait_slot}) FILTER (WHERE j.state IN ({COMPLETED}, {FAILED}) AND j.started_on IS NOT NULL) AS waits,
            array_agg({run_slot}) FILTER (WHERE j.state IN ({COMPLETED}, {FAILED}) AND j.started_on IS NOT NULL) AS runs
          FROM {schema}.{table} j
          WHERE j.name = n.name AND j.completed_on >= w.w_start AND j.completed_on < w.w_end
        ) done ON true
      ) throughput ON true"
    )
}

/// The columns [`throughput_join`] adds to the counted row.
pub(crate) const THROUGHPUT_COLUMNS: &str = "throughput.w_start, throughput.w_end, throughput.created_delta, \
    throughput.completed_delta, throughput.failed_delta, throughput.wait_bins, throughput.run_bins, \
    throughput.ready_oldest_seconds";

/// Assignments writing a throughput pass's counts onto the queue row, from the counted row `c`.
pub(crate) fn throughput_assignments() -> &'static str {
    "created_delta = COALESCE(c.created_delta, 0),
      completed_delta = COALESCE(c.completed_delta, 0),
      failed_delta = COALESCE(c.failed_delta, 0),
      delta_seconds = CASE WHEN c.w_start IS NOT NULL
        THEN GREATEST(round(extract(epoch FROM (c.w_end - c.w_start)))::int, 0) END,
      delta_on = GREATEST(queue.delta_on, c.w_end),
      wait_bins = c.wait_bins,
      run_bins = c.run_bins,
      ready_oldest_seconds = COALESCE(c.ready_oldest_seconds, 0),"
}

/// Columns of a stats reading, from the queue table aliased as `queue`.
pub(crate) fn reading_columns(captured_on: &str, cache_age: &str, backoff: &str) -> String {
    format!(
        "queue.name, queue.deferred_count, queue.queued_count, queue.ready_count, queue.active_count,
      queue.failed_count, queue.total_count, queue.created_delta, queue.completed_delta, queue.failed_delta,
      queue.delta_seconds, queue.delta_on, queue.wait_bins, queue.run_bins, queue.ready_oldest_seconds,
      queue.table_name, {captured_on} AS captured_on, {cache_age} AS cache_age_ms, {backoff} AS monitor_backoff"
    )
}

/// `$1` queue. The counts the monitor cached on the queue row, how old they are, and whether the
/// vacuum backoff is holding counting off.
pub(crate) fn queue_stats_cache(schema: &SchemaName) -> String {
    let columns = reading_columns(
        "queue.monitor_on",
        &format!("(extract(epoch FROM ({schema}.job_now() - queue.monitor_on)) * 1000)::float8"),
        &format!("(SELECT monitor_backoff_on > {schema}.job_now() FROM {schema}.version)"),
    );
    format!("SELECT {columns} FROM {schema}.queue queue WHERE queue.name = $1")
}

/// `$1` queue names. Copies each queue's cached counts into a queue_stats snapshot.
pub(crate) fn insert_queue_stats(schema: &SchemaName) -> String {
    format!(
        "INSERT INTO {schema}.queue_stats
      (name, deferred_count, queued_count, ready_count, active_count, failed_count, total_count,
       created_delta, completed_delta, failed_delta, delta_seconds, delta_on,
       wait_bins, run_bins, ready_oldest_seconds, captured_on)
    SELECT name, deferred_count, queued_count, ready_count, active_count, failed_count, total_count,
      created_delta, completed_delta, failed_delta, delta_seconds, delta_on,
      wait_bins, run_bins, ready_oldest_seconds, {schema}.job_now()
    FROM {schema}.queue
    WHERE name = ANY($1::text[])"
    )
}

const SNAPSHOT_COLUMNS: &str = "name, deferred_count, queued_count, ready_count, active_count, failed_count, \
    total_count, created_delta, completed_delta, failed_delta, delta_seconds, delta_on, wait_bins, run_bins, \
    ready_oldest_seconds, NULL::text AS table_name, captured_on, NULL::float8 AS cache_age_ms, \
    NULL::bool AS monitor_backoff";

/// `$1` queue, `$2` from, `$3` to, `$4` limit. Recorded snapshots, newest first.
pub(crate) fn queue_stats_history(schema: &SchemaName) -> String {
    format!(
        "SELECT {SNAPSHOT_COLUMNS}
    FROM {schema}.queue_stats
    WHERE name = $1
      AND ($2::timestamptz IS NULL OR captured_on >= $2)
      AND ($3::timestamptz IS NULL OR captured_on <= $3)
    ORDER BY captured_on DESC
    LIMIT $4"
    )
}

/// `$1` queue, `$2` from, `$3` to, `$4` limit, `$5` bucket width in seconds or the most buckets.
/// Recorded snapshots grouped into epoch-aligned buckets, newest first. Gauges collapse with
/// `aggregate` by capture time; counters are summed by the end of the interval they cover, and a
/// counter bucket without a capture folds into the newest gauge bucket at or before it.
pub(crate) fn queue_stats_history_bucketed(
    schema: &SchemaName,
    aggregate: StatsAggregate,
    bucket: StatsBucket,
) -> String {
    let (width, limit) = match bucket {
        StatsBucket::Seconds(_) => (
            "WITH w AS (SELECT greatest($5, 1)::bigint AS secs)".to_string(),
            "$4",
        ),
        StatsBucket::MaxDataPoints(_) => (
            format!(
                "WITH extent AS (
      SELECT min(captured_on) AS lo, max(captured_on) AS hi FROM {schema}.queue_stats WHERE name = $1
    ),
    bounds AS (
      SELECT greatest(coalesce($2::timestamptz, lo), lo) AS lo, least(coalesce($3::timestamptz, hi), hi) AS hi
      FROM extent
    ),
    w AS (
      SELECT greatest(1, ceil(extract(epoch FROM (hi - lo))::float8 / greatest($5, 1)::float8)::bigint) AS secs
      FROM bounds
    )"
            ),
            "least($4, $5)",
        ),
    };
    let bucket_of = |column: &str| {
        format!(
            "to_timestamp(floor(extract(epoch FROM {column})::float8 / w.secs::float8) * w.secs::float8)"
        )
    };
    let gauge = |column: &str| aggregate.sql(column);
    let (captured, delta) = (
        bucket_of("captured_on"),
        bucket_of("delta_on"),
    );
    let (deferred, queued, ready, active, failed, total) = (
        gauge("deferred_count"),
        gauge("queued_count"),
        gauge("ready_count"),
        gauge("active_count"),
        gauge("failed_count"),
        gauge("total_count"),
    );
    format!(
        "{width},
    gauges AS (
      SELECT {captured} AS bucket,
        {deferred} AS deferred_count, {queued} AS queued_count, {ready} AS ready_count,
        {active} AS active_count, {failed} AS failed_count, {total} AS total_count
      FROM {schema}.queue_stats, w
      WHERE name = $1
        AND ($2::timestamptz IS NULL OR captured_on >= $2)
        AND ($3::timestamptz IS NULL OR captured_on <= $3)
      GROUP BY 1
    ),
    counters AS (
      SELECT {delta} AS bucket,
        sum(created_delta)::int AS created_delta, sum(completed_delta)::int AS completed_delta,
        sum(failed_delta)::int AS failed_delta, sum(delta_seconds)::int AS delta_seconds,
        max(delta_on) AS delta_on, max(ready_oldest_seconds) AS ready_oldest_seconds
      FROM {schema}.queue_stats, w
      WHERE name = $1
        AND delta_on IS NOT NULL
        AND ($2::timestamptz IS NULL OR delta_on >= $2)
        AND ($3::timestamptz IS NULL OR delta_on <= $3)
      GROUP BY 1
    ),
    placed AS (
      SELECT
        COALESCE(
          max(g.bucket) OVER (ORDER BY COALESCE(g.bucket, c.bucket) ROWS UNBOUNDED PRECEDING),
          min(g.bucket) OVER ()
        ) AS bucket,
        g.deferred_count, g.queued_count, g.ready_count, g.active_count, g.failed_count, g.total_count,
        c.created_delta, c.completed_delta, c.failed_delta, c.delta_seconds, c.delta_on, c.ready_oldest_seconds,
        c.bucket AS counter_bucket
      FROM gauges g FULL JOIN counters c ON c.bucket = g.bucket
    ),
    passes AS (
      SELECT {delta} AS counter_bucket, wait_bins, run_bins
      FROM {schema}.queue_stats, w
      WHERE name = $1
        AND delta_on IS NOT NULL
        AND wait_bins IS NOT NULL
        AND ($2::timestamptz IS NULL OR delta_on >= $2)
        AND ($3::timestamptz IS NULL OR delta_on <= $3)
    ),
    slots AS (
      SELECT p.bucket, u.slot, coalesce(sum(u.w), 0)::int AS w, coalesce(sum(u.r), 0)::int AS r
      FROM (SELECT DISTINCT bucket, counter_bucket FROM placed) p
        JOIN passes ps ON ps.counter_bucket = p.counter_bucket,
        unnest(ps.wait_bins, ps.run_bins) WITH ORDINALITY AS u(w, r, slot)
      GROUP BY 1, 2
    ),
    histograms AS (
      SELECT bucket, array_agg(w ORDER BY slot) AS wait_bins, array_agg(r ORDER BY slot) AS run_bins
      FROM slots
      GROUP BY 1
    ),
    folded AS (
      SELECT bucket,
        max(deferred_count)::int AS deferred_count, max(queued_count)::int AS queued_count,
        max(ready_count)::int AS ready_count, max(active_count)::int AS active_count,
        max(failed_count)::int AS failed_count, max(total_count)::int AS total_count,
        sum(created_delta)::int AS created_delta, sum(completed_delta)::int AS completed_delta,
        sum(failed_delta)::int AS failed_delta, sum(delta_seconds)::int AS delta_seconds,
        max(delta_on) AS delta_on, max(ready_oldest_seconds)::int AS ready_oldest_seconds
      FROM placed
      WHERE bucket IS NOT NULL
      GROUP BY 1
    )
    SELECT $1::text AS name,
      COALESCE(f.deferred_count, 0) AS deferred_count, COALESCE(f.queued_count, 0) AS queued_count,
      COALESCE(f.ready_count, 0) AS ready_count, COALESCE(f.active_count, 0) AS active_count,
      COALESCE(f.failed_count, 0) AS failed_count, COALESCE(f.total_count, 0) AS total_count,
      f.created_delta, f.completed_delta, f.failed_delta, f.delta_seconds, f.delta_on,
      h.wait_bins, h.run_bins, f.ready_oldest_seconds, NULL::text AS table_name,
      f.bucket AS captured_on, NULL::float8 AS cache_age_ms, NULL::bool AS monitor_backoff
    FROM folded f
      LEFT JOIN histograms h ON h.bucket = f.bucket
    ORDER BY f.bucket DESC
    LIMIT {limit}"
    )
}

/// Creates the queue_stats day partitions for today and tomorrow (UTC) that are missing.
pub(crate) fn ensure_queue_stats_partitions(schema: &SchemaName) -> String {
    let namespace = literal(schema.resolved());
    let ahead = PARTITIONS_AHEAD - 1;
    format!(
        "DO $$
    DECLARE
      d date;
      i int;
      part_name text;
    BEGIN
      FOR i IN 0..{ahead} LOOP
        d := ({schema}.job_now() AT TIME ZONE 'UTC')::date + i;
        part_name := 'queue_stats_' || to_char(d, 'YYYYMMDD');
        IF NOT EXISTS (
          SELECT 1 FROM pg_class c
          JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE n.nspname = {namespace} AND c.relname = part_name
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
    $$"
    )
}

/// Drops the queue_stats day partitions older than `days` (UTC).
pub(crate) fn drop_old_queue_stats_partitions(schema: &SchemaName, days: u32) -> String {
    let namespace = literal(schema.resolved());
    format!(
        "DO $$
    DECLARE
      r record;
      cutoff date := ({schema}.job_now() AT TIME ZONE 'UTC')::date - {days};
      suffix text;
    BEGIN
      FOR r IN
        SELECT c.relname
        FROM pg_inherits i
        JOIN pg_class p ON p.oid = i.inhparent
        JOIN pg_class c ON c.oid = i.inhrelid
        JOIN pg_namespace n ON n.oid = p.relnamespace
        WHERE n.nspname = {namespace} AND p.relname = 'queue_stats'
      LOOP
        suffix := substring(r.relname FROM 'queue_stats_(.*)$');
        IF suffix ~ '^[0-9]{{8}}$' AND to_date(suffix, 'YYYYMMDD') < cutoff THEN
          EXECUTE 'DROP TABLE IF EXISTS {schema}.' || quote_ident(r.relname);
        END IF;
      END LOOP;
    END;
    $$"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn throughput_window_resets_after_two_passes_or_two_hours() {
        assert_eq!(
            StatsPass::throughput(60),
            StatsPass::Throughput {
                reset_seconds: 7200
            }
        );
        assert_eq!(
            StatsPass::throughput(5000),
            StatsPass::Throughput {
                reset_seconds: 10_000
            }
        );
    }

    #[test]
    fn latency_slot_uses_the_upstream_scale() {
        let slot = latency_slot("x");
        assert!(slot.contains("-4.605170185988091"));
        assert!(slot.contains("0.34657359027997264"));
        assert!(slot.contains(", 47)"));
    }

    #[test]
    fn bucketed_history_caps_auto_mode_at_its_points() {
        let schema = SchemaName::default();
        let auto = queue_stats_history_bucketed(
            &schema,
            StatsAggregate::Avg,
            StatsBucket::MaxDataPoints(10),
        );
        assert!(auto.contains("LIMIT least($4, $5)"));
        assert!(auto.contains("round(avg(queued_count))::int"));
        let fixed = queue_stats_history_bucketed(
            &schema,
            StatsAggregate::Max,
            StatsBucket::Seconds(60),
        );
        assert!(fixed.ends_with("LIMIT $4"));
    }
}

//! The statements that claim jobs: the plain fetch, and the two steps of a fetch with a group
//! option (a bounded window, then a hop over waiting groups).
//!
//! Every statement binds `$1` and `$2` the priority range, `$3` the default group limit, `$4` the
//! per-tier limits as JSON and `$5` the groups to skip; each may be NULL. The group hop binds its
//! own parameters after those, in the order [`GroupHop`] lists them.

use super::{
    jobs::{DETAIL_COLUMNS, JOB_COLUMNS},
    sql::{ACTIVE, FAILED, KEY_STRICT_FIFO, RETRY, literal},
};
use crate::domain::{QueueName, QueuePolicy, SchemaName};

/// What a fetch asks for, besides the queue.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Fetch {
    pub(crate) policy: QueuePolicy,
    pub(crate) limit: u32,
    pub(crate) details: bool,
    pub(crate) ignore_start_after: bool,
    pub(crate) group_limited: bool,
    /// Whether each job's stored trace context comes back too.
    pub(crate) trace_context: bool,
}

/// The status columns of a group window, beside the claimed jobs.
pub(crate) const WINDOW_LOCKED: &str = "window_locked";
pub(crate) const WINDOW_READ: &str = "window_read";
pub(crate) const WINDOW_FILTERED: &str = "window_filtered";
pub(crate) const WINDOW_INDEX_READY: &str = "window_index_ready";
/// The last group a hop visited, beside the claimed jobs.
pub(crate) const HOP_CURSOR: &str = "hop_cursor";

/// The pieces the fetch statements share.
struct FetchSql<'a> {
    schema: &'a SchemaName,
    table: &'a str,
    queue: String,
    fetch: Fetch,
}

impl<'a> FetchSql<'a> {
    fn new(schema: &'a SchemaName, table: &'a str, name: &QueueName, fetch: Fetch) -> Self {
        Self {
            schema,
            table,
            queue: literal(name.as_str()),
            fetch,
        }
    }

    /// The running jobs of each group, as one JSON object, when group limits count.
    fn group_counts_cte(&self) -> String {
        let Self {
            schema,
            table,
            queue,
            ..
        } = self;
        match self.fetch.group_limited {
            true => format!(
                "active_groups AS MATERIALIZED (
      SELECT COALESCE(jsonb_object_agg(group_id, running), '{{}}'::jsonb) AS counts
      FROM (
        SELECT group_id, count(*)::int AS running
        FROM {schema}.{table}
        WHERE name = {queue} AND state = {ACTIVE} AND group_id IS NOT NULL
        GROUP BY group_id
      ) running_groups
    ),
    "
            ),
            false => String::new(),
        }
    }

    /// The running jobs of the group of the row aliased `alias`.
    fn running(alias: &str) -> String {
        format!("COALESCE(((SELECT counts FROM active_groups) ->> {alias}.group_id)::int, 0)")
    }

    /// The limit of the group of the row aliased `alias`, from its tier.
    fn group_limit(alias: &str) -> String {
        format!("COALESCE(($4::text::jsonb ->> {alias}.group_tier)::int, $3::int)")
    }

    /// The conditions every waiting job the fetch may claim meets.
    fn base(&self, alias: &str) -> String {
        let Self { schema, queue, .. } = self;
        let started = match self.fetch.ignore_start_after {
            true => String::new(),
            false => format!("\n        AND {alias}.start_after <= {schema}.job_now()"),
        };
        format!(
            "{alias}.name = {queue}
        AND {alias}.state < {ACTIVE}
        AND NOT {alias}.blocked
        AND NOT EXISTS (SELECT 1 FROM {schema}.queue pq WHERE pq.name = {queue} AND pq.paused_on IS NOT NULL){started}
        AND ($1::int IS NULL OR {alias}.priority >= $1)
        AND ($2::int IS NULL OR {alias}.priority <= $2)"
        )
    }

    /// Skips a job whose key already has an active job, under the singleton policies.
    fn singleton_probe(&self, alias: &str) -> Option<String> {
        let Self { schema, table, .. } = self;
        matches!(
            self.fetch.policy,
            QueuePolicy::Singleton | QueuePolicy::Stately
        )
        .then(|| {
            format!(
                "NOT EXISTS (
            SELECT 1 FROM {schema}.{table} running
            WHERE running.name = {alias}.name
              AND running.state = {ACTIVE}
              AND running.policy = '{policy}'
              AND COALESCE(running.singleton_key, '') = COALESCE({alias}.singleton_key, ''))",
                policy = self.fetch.policy
            )
        })
    }

    /// Takes only each key's head job, under the key strict FIFO policy.
    fn strict_fifo(&self) -> Option<String> {
        let Self {
            schema,
            table,
            queue,
            ..
        } = self;
        matches!(
            self.fetch.policy,
            QueuePolicy::KeyStrictFifo
        )
        .then(|| {
            format!(
                "j.id IN (
            SELECT DISTINCT ON (h.singleton_key) h.id
            FROM {schema}.{table} h
            WHERE h.name = {queue}
              AND h.state < {ACTIVE}
              AND NOT h.blocked
              AND h.policy = {KEY_STRICT_FIFO}
              AND h.start_after <= {schema}.job_now()
            ORDER BY h.singleton_key, h.state DESC, h.created_on, h.id)
          AND NOT EXISTS (
            SELECT 1 FROM {schema}.{table} b
            WHERE b.name = j.name
              AND b.singleton_key = j.singleton_key
              AND b.state IN ({ACTIVE}, {RETRY}, {FAILED})
              AND b.policy = {KEY_STRICT_FIFO}
              AND b.id <> j.id)"
            )
        })
    }

    /// The group filters for the row aliased `alias`: groups to skip, and groups at their limit.
    fn group_filters(&self, alias: &str) -> String {
        let skipped = format!(
            "($5::text[] IS NULL OR {alias}.group_id IS NULL OR NOT {alias}.group_id = ANY($5))"
        );
        match self.fetch.group_limited {
            true => format!(
                "{skipped}
        AND ({alias}.group_id IS NULL OR {running} < {limit})",
                running = Self::running(alias),
                limit = Self::group_limit(alias)
            ),
            false => skipped,
        }
    }

    /// The columns `next` selects for the claim.
    fn next_columns(&self) -> String {
        let running = match self.fetch.group_limited {
            true => format!(
                ", j.group_tier, {} AS group_running",
                Self::running("j")
            ),
            false => String::new(),
        };
        format!("j.id, j.singleton_key, j.group_id, j.priority, j.created_on{running}")
    }

    /// `ranked` and `claimed`: picks from `next` one job per key under the singleton policies and
    /// no more than each group's room, and marks them active.
    fn claim(&self) -> String {
        let Self {
            schema,
            table,
            queue,
            ..
        } = self;
        let one_per_key = matches!(
            self.fetch.policy,
            QueuePolicy::Singleton | QueuePolicy::Stately
        );
        let rank = match one_per_key {
            true => {
                "row_number() OVER (PARTITION BY singleton_key ORDER BY priority DESC, created_on)"
            }
            false => "1",
        };
        let (group_rank, group_check) = match self.fetch.group_limited {
            true => (
                ", row_number() OVER (PARTITION BY group_id ORDER BY priority DESC, created_on) AS group_rank, group_running, group_tier",
                "AND (j.group_id IS NULL OR ranked.group_running + ranked.group_rank <= COALESCE(($4::text::jsonb ->> ranked.group_tier)::int, $3::int))",
            ),
            false => ("", ""),
        };
        let columns = [
            Some(JOB_COLUMNS),
            self.fetch.details.then_some(DETAIL_COLUMNS),
            self.fetch.trace_context.then_some("j.trace_context"),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(", ");
        format!(
            "ranked AS (
      SELECT id, group_id, {rank} AS rank{group_rank} FROM next
    ),
    claimed AS (
      UPDATE {schema}.{table} j SET
        state = {ACTIVE},
        started_on = {schema}.job_now(),
        heartbeat_on = {schema}.job_now(),
        retry_count = CASE WHEN j.started_on IS NOT NULL THEN j.retry_count + 1 ELSE j.retry_count END
      FROM ranked
      WHERE j.name = {queue} AND j.id = ranked.id AND ranked.rank = 1
        {group_check}
      RETURNING {columns}, j.priority AS claim_priority, j.created_on AS claim_created_on
    )"
        )
    }

    /// `next`: locks up to the batch from `candidates`, rechecking what a peer may have changed.
    fn lock_candidates(&self) -> String {
        let Self {
            schema,
            table,
            queue,
            ..
        } = self;
        format!(
            "next AS (
      SELECT {columns}
      FROM candidates c
      JOIN {schema}.{table} j ON j.name = {queue} AND j.id = c.id
      WHERE {base}
      ORDER BY c.priority DESC, c.created_on
      LIMIT {limit}
      FOR UPDATE OF j SKIP LOCKED
    )",
            columns = self.next_columns(),
            base = self.base("j"),
            limit = self.fetch.limit
        )
    }
}

/// Claims up to `limit` jobs that are ready and marks them active. Group limits count only when
/// `group_limited`.
pub(crate) fn fetch_next_jobs(
    schema: &SchemaName,
    table: &str,
    name: &QueueName,
    fetch: Fetch,
) -> String {
    let sql = FetchSql::new(schema, table, name, fetch);
    let policy = [sql.singleton_probe("j"), sql.strict_fifo()]
        .into_iter()
        .flatten()
        .map(|condition| format!("\n        AND {condition}"))
        .collect::<String>();
    format!(
        "WITH {counts}next AS (
      SELECT {columns}
      FROM {schema}.{table} j
      WHERE {base}
        AND {groups}{policy}
      ORDER BY j.priority DESC, j.created_on
      LIMIT {limit}
      FOR UPDATE OF j SKIP LOCKED
    ),
    {claim}
    SELECT * FROM claimed ORDER BY claim_priority DESC, claim_created_on",
        counts = sql.group_counts_cte(),
        columns = sql.next_columns(),
        base = sql.base("j"),
        groups = sql.group_filters("j"),
        limit = fetch.limit,
        claim = sql.claim()
    )
}

/// Step one of a fetch with a group option, on any policy but key strict FIFO. It claims like
/// [`fetch_next_jobs`], from at most `window` waiting jobs in fetch order, which bounds what a
/// skipped group's backlog costs the read.
///
/// Every row carries [`WINDOW_LOCKED`], the jobs the lock step took. When that falls short of the
/// batch, it also carries [`WINDOW_READ`] (waiting jobs in the window), [`WINDOW_FILTERED`] (those
/// the group filters removed) and [`WINDOW_INDEX_READY`] (the group index is valid). With no job
/// claimed, one row carries only these.
pub(crate) fn fetch_group_window(
    schema: &SchemaName,
    table: &str,
    name: &QueueName,
    fetch: Fetch,
    window: u32,
) -> String {
    let sql = FetchSql::new(schema, table, name, fetch);
    let probe = sql
        .singleton_probe("j")
        .map(|probe| format!("\n        AND {probe}"))
        .unwrap_or_default();
    let limit = fetch.limit;
    format!(
        "WITH {counts}scan AS (
      SELECT j.id, j.name, j.priority, j.created_on, j.group_id, j.group_tier, j.singleton_key
      FROM {schema}.{table} j
      WHERE {base}
      ORDER BY j.priority DESC, j.created_on
      LIMIT {window}
    ),
    candidates AS (
      SELECT j.id, j.priority, j.created_on
      FROM scan j
      WHERE {groups}{probe}
    ),
    window_status AS MATERIALIZED (
      SELECT r.read_cnt, r.read_cnt - p.passed_cnt AS filtered_cnt
      FROM (SELECT count(*)::int AS read_cnt FROM scan) r
      CROSS JOIN (SELECT count(*)::int AS passed_cnt FROM scan j WHERE {groups}) p
    ),
    {next},
    {claim}
    SELECT s.*, c.*
    FROM (
      SELECT l.locked AS {WINDOW_LOCKED},
        CASE WHEN l.locked < {limit} THEN (SELECT read_cnt FROM window_status) END AS {WINDOW_READ},
        CASE WHEN l.locked < {limit} THEN (SELECT filtered_cnt FROM window_status) END AS {WINDOW_FILTERED},
        CASE WHEN l.locked < {limit} THEN COALESCE((
          SELECT i.indisvalid FROM pg_catalog.pg_index i
          WHERE i.indexrelid = to_regclass('{schema}.{table}_i18')
        ), false) END AS {WINDOW_INDEX_READY}
      FROM (SELECT count(*)::int AS locked FROM next) l
    ) s
    LEFT JOIN claimed c ON true
    ORDER BY c.claim_priority DESC, c.claim_created_on",
        counts = sql.group_counts_cte(),
        base = sql.base("j"),
        groups = sql.group_filters("j"),
        next = sql.lock_candidates(),
        claim = sql.claim()
    )
}

/// How a group hop walks the waiting groups.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct GroupHop {
    /// The last group the previous hop on this queue visited: the hop starts after it and wraps
    /// around. Bound after `$5` when present.
    pub(crate) cursor: Option<String>,
    /// The hop stops once this many visited groups can take a job.
    pub(crate) max_groups: u32,
    /// The most waiting groups the hop visits, skipped ones included.
    pub(crate) max_visits: u32,
    /// The highest local limit of a worker with a local group limit; bound after the cursor,
    /// then the jobs it holds per group as JSON.
    pub(crate) local_max: Option<u32>,
    /// The highest database group limit any tier allows.
    pub(crate) max_group_limit: u32,
}

impl GroupHop {
    /// The positions of the hop's own parameters: the cursor, then the local limit and counts.
    fn params(&self) -> (Option<String>, Option<(String, String)>) {
        let cursor = self.cursor.as_ref().map(|_| "$6::text".to_string());
        let next = 6 + u8::from(cursor.is_some());
        let local = self.local_max.map(|_| {
            (
                format!("${next}::int"),
                format!("${}::text::jsonb", next + 1),
            )
        });
        (cursor, local)
    }
}

/// Step two of a fetch with a group option, after the window came up short because the group
/// filters removed jobs. It visits waiting groups in group order through the group index,
/// starting after the cursor, until enough of them can take a job. A skipped group costs one
/// index seek, however deep its backlog. A visited group gives its first jobs up to its room,
/// which the tier of its first claimable job sets.
///
/// Every row carries [`HOP_CURSOR`], the last group visited. With no job claimed, one row carries
/// only that.
pub(crate) fn fetch_group_hop(
    schema: &SchemaName,
    table: &str,
    name: &QueueName,
    fetch: Fetch,
    hop: &GroupHop,
) -> String {
    let sql = FetchSql::new(schema, table, name, fetch);
    let queue = &sql.queue;
    let limit = fetch.limit;
    let (cursor, local) = hop.params();
    let running = FetchSql::running("v");
    let skip = [
        Some("($5::text[] IS NULL OR v.group_id <> ALL($5))".to_string()),
        fetch
            .group_limited
            .then(|| format!("{running} < {}", hop.max_group_limit)),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>()
    .join("\n            AND ");
    let capacity = [
        Some(limit.to_string()),
        fetch.group_limited.then(|| {
            format!(
                "GREATEST({} - {running}, 0)",
                FetchSql::group_limit("f")
            )
        }),
        local.as_ref().map(|(max, active)| {
            format!("GREATEST({max} - COALESCE(({active} ->> v.group_id)::int, 0), 0)")
        }),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>()
    .join(", ");
    let probe = |alias: &str| {
        sql.singleton_probe(alias)
            .map(|probe| format!("\n              AND {probe}"))
            .unwrap_or_default()
    };
    let first_job_cap = format!(
        "(
            SELECT LEAST({capacity})
            FROM {schema}.{table} f
            WHERE {base}
              AND f.group_id = v.group_id{probe}
            ORDER BY f.priority DESC, f.created_on
            LIMIT 1
          )",
        base = sql.base("f"),
        probe = probe("f")
    );
    let visit = |after: Option<&str>| {
        let after = after
            .map(|after| format!("\n              AND g.group_id > {after}"))
            .unwrap_or_default();
        format!(
            "
          SELECT v.group_id, CASE WHEN {skip}
            THEN {first_job_cap} END AS cap
          FROM (
            SELECT g.group_id
            FROM {schema}.{table} g
            WHERE g.name = {queue}
              AND g.state < {ACTIVE}
              AND NOT g.blocked
              AND g.group_id IS NOT NULL{after}
            ORDER BY g.group_id
            LIMIT 1
          ) v
          OFFSET 0"
        )
    };
    let passes = "(COALESCE(s.cap, 0) > 0)::int";
    let keep_walking = format!(
        "h.ord < {} AND h.passed < {}",
        hop.max_visits, hop.max_groups
    );
    let (wrap, wrap_groups) = match &cursor {
        Some(cursor) => (
            format!(
                "
    hop_before AS (
      SELECT s.group_id, a.ord, s.cap, a.passed + {passes} AS passed
      FROM (SELECT count(*)::int + 1 AS ord, COALESCE(max(passed), 0) AS passed FROM hop_after) a
      CROSS JOIN LATERAL ({first}
      ) s
      WHERE a.ord <= {max_visits} AND a.passed < {max_groups}
      UNION ALL
      SELECT s.group_id, h.ord + 1, s.cap, h.passed + {passes}
      FROM hop_before h
      CROSS JOIN LATERAL ({next}
      ) s
      WHERE {keep_walking} AND h.group_id < {cursor}
    ),",
                first = visit(None),
                next = visit(Some("h.group_id")),
                max_visits = hop.max_visits,
                max_groups = hop.max_groups
            ),
            format!(
                "
      UNION ALL
      SELECT group_id, ord, cap FROM hop_before
      WHERE group_id <= {cursor}"
            ),
        ),
        None => (String::new(), String::new()),
    };
    format!(
        "WITH RECURSIVE {counts}hop_after AS (
      SELECT s.group_id, 1 AS ord, s.cap, {passes} AS passed
      FROM ({first}
      ) s
      UNION ALL
      SELECT s.group_id, h.ord + 1, s.cap, h.passed + {passes}
      FROM hop_after h
      CROSS JOIN LATERAL ({next}
      ) s
      WHERE {keep_walking}
    ),{wrap}
    hop_groups AS MATERIALIZED (
      SELECT group_id, ord, cap FROM hop_after{wrap_groups}
    ),
    candidates AS (
      SELECT c.id, c.priority, c.created_on
      FROM hop_groups h
      CROSS JOIN LATERAL (
        SELECT j.id, j.priority, j.created_on
        FROM {schema}.{table} j
        WHERE {base}
          AND j.group_id = h.group_id{probe_j}
        ORDER BY j.priority DESC, j.created_on
        LIMIT COALESCE(h.cap, 0)
      ) c
      WHERE h.cap > 0
      ORDER BY c.priority DESC, c.created_on
      LIMIT {candidates}
    ),
    {lock},
    {claim}
    SELECT s.*, c.*
    FROM (SELECT (SELECT group_id FROM hop_groups ORDER BY ord DESC LIMIT 1) AS {HOP_CURSOR}) s
    LEFT JOIN claimed c ON true
    ORDER BY c.claim_priority DESC, c.claim_created_on",
        counts = sql.group_counts_cte(),
        first = visit(cursor.as_deref()),
        next = visit(Some("h.group_id")),
        base = sql.base("j"),
        probe_j = probe("j"),
        candidates = 4 * limit,
        lock = sql.lock_candidates(),
        claim = sql.claim()
    )
}

/// `$1` queue, `$2` groups. The running jobs of each group.
pub(crate) fn active_group_counts(schema: &SchemaName, table: &str) -> String {
    format!(
        "SELECT group_id, count(*)::int AS count
    FROM {schema}.{table}
    WHERE name = $1
      AND state = {ACTIVE}
      AND group_id = ANY($2::text[])
    GROUP BY group_id"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fetch(policy: QueuePolicy, group_limited: bool) -> Fetch {
        Fetch {
            policy,
            limit: 5,
            details: false,
            ignore_start_after: false,
            group_limited,
            trace_context: false,
        }
    }

    fn queue() -> QueueName {
        QueueName::try_from("q").unwrap()
    }

    #[test]
    fn singleton_fetch_takes_one_job_per_key() {
        let sql = fetch_next_jobs(
            &SchemaName::default(),
            "job_common",
            &queue(),
            fetch(QueuePolicy::Singleton, false),
        );
        assert!(sql.contains("PARTITION BY singleton_key"));
        assert!(sql.contains("running.policy = 'singleton'"));
    }

    #[test]
    fn the_window_reads_a_bounded_scan_and_reports_its_status() {
        let sql = fetch_group_window(
            &SchemaName::default(),
            "job_common",
            &queue(),
            fetch(QueuePolicy::Standard, true),
            500,
        );
        assert!(sql.contains("LIMIT 500"));
        assert!(sql.contains("to_regclass('pgboss.job_common_i18')"));
        assert!(sql.contains(WINDOW_FILTERED));
    }

    #[test]
    fn the_hop_numbers_its_own_parameters_after_the_filter() {
        let hop = GroupHop {
            cursor: Some("g".into()),
            max_groups: 50,
            max_visits: 500,
            local_max: Some(2),
            max_group_limit: 3,
        };
        let sql = fetch_group_hop(
            &SchemaName::default(),
            "job_common",
            &queue(),
            fetch(QueuePolicy::Standard, true),
            &hop,
        );
        assert!(sql.contains("$6::text"));
        assert!(sql.contains("$7::int"));
        assert!(sql.contains("$8::text::jsonb"));
        assert!(sql.contains("hop_before"));
        let fresh = GroupHop {
            cursor: None,
            local_max: None,
            ..hop
        };
        let sql = fetch_group_hop(
            &SchemaName::default(),
            "job_common",
            &queue(),
            fetch(QueuePolicy::Standard, false),
            &fresh,
        );
        assert!(!sql.contains("$6"));
        assert!(!sql.contains("hop_before"));
    }
}

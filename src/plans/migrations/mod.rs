//! Schema migrations from version 25, the oldest pg-boss 12 can migrate, up to the latest.
//!
//! A migration is the DDL its version adds, run in one locked transaction with every other pending
//! migration, plus the index builds it enqueues for BAM to run afterwards (see [`crate::schema::bam`]).

pub(crate) mod bam;
mod history;
mod rollbacks;
mod snapshots;
mod steps;

use std::ops::RangeInclusive;

use crate::{
    domain::{BamStatus, QueuePolicy, SchemaName},
    plans::{
        job_table::{BASE_JOB_TABLE, COMMON_JOB_TABLE},
        sql::{dollar_quoted, literal, locked},
    },
};

/// Whitespace around the commands enqueued before pg-boss 12.28. They are stored with it, and BAM
/// runs a row only when its text is exactly what the migration enqueues, so it is part of the command.
const LEGACY_COMMAND_PADDING: &str = "\n          ";

/// The DDL one schema version adds over the previous one.
pub(crate) struct Migration {
    pub(crate) version: i32,
    install: fn(&SchemaName) -> Vec<String>,
    /// The DDL that returns the schema to the previous version.
    uninstall: fn(&SchemaName) -> Vec<String>,
    /// Whether this version changes `create_queue`, which then gets its latest definition.
    redefines_create_queue: bool,
    async_commands: &'static [AsyncCommand],
}

impl Migration {
    fn previous(&self) -> i32 {
        self.version - 1
    }
}

/// An index build a migration leaves to BAM, because it cannot run in a transaction.
pub(crate) struct AsyncCommand {
    name: &'static str,
    target: AsyncTarget,
    /// Padded the way pg-boss stored it before 12.28.
    legacy: bool,
    /// The command for the base job table; it is rewritten for each table it targets.
    command: fn(&SchemaName) -> String,
}

/// Which job tables an async command is enqueued for.
#[derive(Debug, Clone, Copy)]
enum AsyncTarget {
    /// `job_common` and every partition.
    AllJobTables,
    /// `job_common` only.
    CommonTable,
    /// `job_common` and the partitions of queues with this policy.
    Policy(QueuePolicy),
}

impl AsyncCommand {
    fn text(&self, schema: &SchemaName) -> String {
        let command = (self.command)(schema);
        if self.legacy {
            format!("{LEGACY_COMMAND_PADDING}{command}{LEGACY_COMMAND_PADDING}")
        } else {
            command
        }
    }

    fn enqueue(&self, schema: &SchemaName, version: i32) -> String {
        let name = literal(self.name);
        let command = dollar_quoted(&self.text(schema));
        match self.target {
            AsyncTarget::AllJobTables => {
                format!("SELECT {schema}.job_table_run_async({name}, {version}, {command})")
            }
            AsyncTarget::CommonTable => format!(
                "SELECT {schema}.job_table_run_async({name}, {version}, {command}, '{COMMON_JOB_TABLE}')"
            ),
            AsyncTarget::Policy(policy) => format!(
                "SELECT {schema}.job_table_run_async({name}, {version}, {command}, targets.table_name, targets.queue_name)
  FROM (
    SELECT '{COMMON_JOB_TABLE}'::text AS table_name, NULL::text AS queue_name
    UNION ALL
    SELECT table_name, name FROM {schema}.queue WHERE partition = true AND policy = '{policy}'
  ) targets"
            ),
        }
    }

    /// The build written out for each table it targets, safe to run again.
    fn inline(&self, schema: &SchemaName, version: i32, partitions: &[Partition]) -> Vec<String> {
        const BUILDS: [&str; 2] = [
            "CREATE INDEX CONCURRENTLY ",
            "CREATE UNIQUE INDEX CONCURRENTLY ",
        ];
        const IF_MISSING: &str = "IF NOT EXISTS ";
        let command = self.text(schema);
        let body = command.trim();
        let rerunnable = BUILDS
            .iter()
            .find_map(|build| body.strip_prefix(build).map(|rest| (build, rest)))
            .filter(|(_, rest)| !rest.starts_with(IF_MISSING))
            .map_or_else(
                || body.to_string(),
                |(build, rest)| format!("{build}{IF_MISSING}{rest}"),
            );
        let partition_tables = partitions
            .iter()
            .filter(|partition| match self.target {
                AsyncTarget::AllJobTables => true,
                AsyncTarget::CommonTable => false,
                AsyncTarget::Policy(policy) => partition.policy == policy,
            })
            .map(|partition| partition.table.as_str());
        std::iter::once(COMMON_JOB_TABLE)
            .chain(partition_tables)
            .map(|table| {
                format!(
                    "-- inlined from {schema}.job_table_run_async (migration v{version}, command: {})\n{}",
                    self.name,
                    format_job_table(&rerunnable, table)
                )
            })
            .collect()
    }

    fn targets(&self, table: &str) -> bool {
        match self.target {
            AsyncTarget::CommonTable => table == COMMON_JOB_TABLE,
            AsyncTarget::AllJobTables | AsyncTarget::Policy(_) => is_job_table(table),
        }
    }
}

/// The oldest installed version a migration can start from.
pub(crate) fn oldest_supported() -> i32 {
    steps::MIGRATIONS
        .first()
        .map(Migration::previous)
        .unwrap_or_default()
}

/// The schema versions whose BAM commands this crate knows, and so may run.
pub(crate) fn bam_versions() -> RangeInclusive<i32> {
    let versions = steps::MIGRATIONS.iter().map(|migration| migration.version);
    versions.clone().min().unwrap_or_default()..=versions.max().unwrap_or_default()
}

/// The script that migrates `schema` from `installed` to the latest version, or `None` when no
/// migration starts at or after `installed`. Index builds are left in `bam` for BAM to run.
pub(crate) fn plan(schema: &SchemaName, installed: i32) -> Option<String> {
    transactional(schema, installed, |migration| {
        migration
            .async_commands
            .iter()
            .map(|command| command.enqueue(schema, migration.version))
            .collect()
    })
}

/// A partitioned queue table, which the index builds of a migration fan out to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Partition {
    /// The partition's table name.
    pub table: String,
    /// The policy of its queue.
    pub policy: QueuePolicy,
}

/// A migration with its index builds written out rather than left for BAM, for a caller that
/// runs no BAM worker: the transaction, then each build on its own after it commits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InlinePlan {
    pub(crate) transactional: String,
    pub(crate) concurrent: Vec<String>,
}

impl InlinePlan {
    /// The whole migration as one script, as `psql` would run it.
    pub(crate) fn script(&self) -> String {
        std::iter::once(self.transactional.clone())
            .chain(self.concurrent.iter().map(|command| format!("{command};")))
            .collect::<Vec<_>>()
            .join("\n")
    }
}

/// Like [`plan`], but with the index builds run inline on `job_common` and `partitions`.
pub(crate) fn plan_inline(
    schema: &SchemaName,
    installed: i32,
    partitions: &[Partition],
) -> Option<InlinePlan> {
    let transactional = transactional(schema, installed, |_| Vec::new())?;
    let concurrent = pending(installed)
        .flat_map(|migration| {
            migration
                .async_commands
                .iter()
                .flat_map(move |command| command.inline(schema, migration.version, partitions))
        })
        .collect();
    Some(InlinePlan {
        transactional,
        concurrent,
    })
}

fn pending(installed: i32) -> impl Iterator<Item = &'static Migration> {
    steps::MIGRATIONS
        .iter()
        .filter(move |migration| migration.previous() >= installed)
}

fn transactional(
    schema: &SchemaName,
    installed: i32,
    deferred: impl Fn(&Migration) -> Vec<String>,
) -> Option<String> {
    let pending: Vec<&Migration> = pending(installed).collect();
    let target = pending.last()?.version;
    let changes = pending.iter().flat_map(|migration| {
        (migration.install)(schema)
            .into_iter()
            .chain(deferred(migration))
    });
    let create_queue = pending
        .iter()
        .any(|migration| migration.redefines_create_queue)
        .then(|| snapshots::or_replace(snapshots::create_queue(schema)));
    let statements = std::iter::once(assert_migration(schema, target))
        .chain(changes)
        .chain(create_queue)
        .chain(std::iter::once(set_version(
            schema, target,
        )))
        .collect::<Vec<_>>();
    Some(locked(schema, statements, None))
}

/// The script that rolls `schema` back from `version` to the version before it, or `None` when
/// this crate has no migration to `version`. Unfinished index builds of `version` are cleared
/// first, so BAM cannot rebuild an index the rollback drops.
pub(crate) fn rollback(schema: &SchemaName, version: i32) -> Option<String> {
    let migration = steps::MIGRATIONS
        .iter()
        .find(|migration| migration.version == version)?;
    let clear_builds = (!migration.async_commands.is_empty()).then(|| {
        format!(
            "DELETE FROM {schema}.bam WHERE version = {version} AND status <> '{}'",
            BamStatus::Completed
        )
    });
    let statements = std::iter::once(assert_migration(
        schema,
        migration.previous(),
    ))
    .chain(clear_builds)
    .chain((migration.uninstall)(schema))
    .chain(std::iter::once(set_version(
        schema,
        migration.previous(),
    )))
    .collect::<Vec<_>>();
    Some(locked(schema, statements, None))
}

/// Divides by zero when `schema` is already at `version`, so a migration another instance already
/// ran fails instead of running twice.
fn assert_migration(schema: &SchemaName, version: i32) -> String {
    format!("SELECT version::int/(version::int-{version}) from {schema}.version")
}

fn set_version(schema: &SchemaName, version: i32) -> String {
    format!("UPDATE {schema}.version SET version = '{version}'")
}

/// A table `job_table_run_async` fans a command out to: `job_common`, or a queue partition named
/// `j` and the hex sha224 of the queue name.
pub(crate) fn is_job_table(table: &str) -> bool {
    const PARTITION_PREFIX: char = 'j';
    const SHA224_HEX_LENGTH: usize = 56;
    table == COMMON_JOB_TABLE
        || table.strip_prefix(PARTITION_PREFIX).is_some_and(|hash| {
            hash.len() == SHA224_HEX_LENGTH
                && hash
                    .chars()
                    .all(|character| matches!(character, '0'..='9' | 'a'..='f'))
        })
}

/// Whether a `bam` row runs a command that the migration of its `version` enqueues as `name` for
/// `table`. Only such a row is run: a role that can write to `bam` must not choose the SQL that an
/// instance runs with its own privileges.
pub(crate) fn is_known_command(
    schema: &SchemaName,
    version: i32,
    name: &str,
    table: &str,
    command: &str,
) -> bool {
    steps::MIGRATIONS
        .iter()
        .filter(|migration| migration.version == version)
        .flat_map(|migration| migration.async_commands)
        .filter(|candidate| candidate.name == name && candidate.targets(table))
        .any(|candidate| format_job_table(&candidate.text(schema), table) == command)
}

/// Rewrites a command for the base `job` table to target `table`, as the SQL `job_table_format`
/// does: `.job` becomes `.table`, and an index name `job_iN` becomes `table_iN`.
pub(crate) fn format_job_table(command: &str, table: &str) -> String {
    let base_table = format!(".{BASE_JOB_TABLE}");
    let index_prefix = format!("{BASE_JOB_TABLE}_i");
    let qualified = replace_where(
        command,
        &base_table,
        &format!(".{table}"),
        |_, after| !after.chars().next().is_some_and(is_word),
    );
    replace_where(
        &qualified,
        &index_prefix,
        &format!("{table}_i"),
        |before, after| {
            !before.chars().next_back().is_some_and(is_word)
                && after
                    .chars()
                    .next()
                    .is_some_and(|next| next.is_ascii_digit())
        },
    )
}

fn is_word(character: char) -> bool {
    character.is_ascii_alphanumeric() || character == '_'
}

/// Replaces each `pattern` in `text` with `replacement` where `matches(text before, text after)`.
fn replace_where(
    text: &str,
    pattern: &str,
    replacement: &str,
    matches: impl Fn(&str, &str) -> bool,
) -> String {
    let mut output = String::with_capacity(text.len());
    let mut consumed = 0;
    for (position, _) in text.match_indices(pattern) {
        let after = &text[position + pattern.len()..];
        output.push_str(&text[consumed..position]);
        output.push_str(if matches(&text[..position], after) {
            replacement
        } else {
            pattern
        });
        consumed = position + pattern.len();
    }
    output.push_str(&text[consumed..]);
    output
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::defaults::SCHEMA_VERSION;

    fn schema() -> SchemaName {
        SchemaName::default()
    }

    #[test]
    fn migrations_form_one_chain_from_25_to_the_latest_version() {
        assert_eq!(oldest_supported(), 25);
        assert_eq!(bam_versions(), 26..=SCHEMA_VERSION);
        for pair in steps::MIGRATIONS.windows(2) {
            assert_eq!(pair[1].previous(), pair[0].version);
        }
    }

    #[test]
    fn plan_runs_every_pending_migration_in_one_locked_transaction() {
        let sql = plan(&schema(), 47).unwrap();
        assert!(sql.starts_with("BEGIN;"));
        assert!(sql.contains("SELECT version::int/(version::int-49) from pgboss.version"));
        assert!(sql.contains("ADD COLUMN IF NOT EXISTS paused_on"));
        assert!(sql.contains("'group_fetch_index_build', 49"));
        assert!(!sql.contains("sent_on"));
        assert!(sql.ends_with("UPDATE pgboss.version SET version = '49';\nCOMMIT;"));
    }

    #[test]
    fn plan_redefines_create_queue_once_when_any_step_changes_it() {
        let sql = plan(&schema(), 25).unwrap();
        assert_eq!(
            sql.matches("FUNCTION pgboss.create_queue(").count(),
            1
        );
        assert!(
            plan(&schema(), 47)
                .unwrap()
                .contains("FUNCTION pgboss.create_queue(")
        );
    }

    #[test]
    fn nothing_is_pending_at_the_latest_version() {
        assert!(plan(&schema(), SCHEMA_VERSION).is_none());
    }

    #[test]
    fn policy_commands_fan_out_to_partitions_of_that_policy() {
        let sql = plan(&schema(), 37).unwrap();
        assert!(sql.contains("WHERE partition = true AND policy = 'key_strict_fifo'"));
    }

    #[test]
    fn format_job_table_rewrites_the_base_table_and_index_names() {
        assert_eq!(
            format_job_table(
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS job_i7 ON pgboss.job (name)",
                "job_common"
            ),
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS job_common_i7 ON pgboss.job_common (name)"
        );
        assert_eq!(
            format_job_table(
                "DROP INDEX CONCURRENTLY IF EXISTS pgboss.job_i5",
                "jabc"
            ),
            "DROP INDEX CONCURRENTLY IF EXISTS pgboss.jabc_i5"
        );
    }

    #[test]
    fn format_job_table_leaves_lookalike_names_alone() {
        assert_eq!(
            format_job_table(
                "SELECT 1 FROM my_job_i1.job_items, x.job_index",
                "t"
            ),
            "SELECT 1 FROM my_job_i1.job_items, x.job_index"
        );
    }

    #[test]
    fn job_tables_are_the_common_table_and_hashed_partitions() {
        assert!(is_job_table("job_common"));
        assert!(is_job_table(&format!(
            "j{}",
            "a".repeat(56)
        )));
        assert!(!is_job_table(&format!(
            "j{}",
            "A".repeat(56)
        )));
        assert!(!is_job_table("job"));
        assert!(!is_job_table("jabc"));
    }

    #[test]
    fn known_commands_match_what_their_migration_enqueues() {
        let schema = schema();
        let command = "CREATE INDEX CONCURRENTLY IF NOT EXISTS job_common_i18 ON pgboss.job_common (name, group_id, priority DESC, created_on, start_after) WHERE state < 'active' AND NOT blocked AND group_id IS NOT NULL";
        assert!(is_known_command(
            &schema,
            49,
            "group_fetch_index_build",
            "job_common",
            command
        ));
        assert!(!is_known_command(
            &schema,
            48,
            "group_fetch_index_build",
            "job_common",
            command
        ));
        assert!(!is_known_command(
            &schema,
            49,
            "group_fetch_index_build",
            "queue",
            command
        ));
        assert!(!is_known_command(
            &schema,
            49,
            "group_fetch_index_build",
            "job_common",
            "DROP TABLE pgboss.job"
        ));
    }

    #[test]
    fn legacy_commands_keep_their_padding() {
        let schema = schema();
        let command = "\n          CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS job_common_i8 ON pgboss.job_common (name, singleton_key) WHERE state IN ('active', 'retry', 'failed') AND policy = 'key_strict_fifo'\n          ";
        assert!(is_known_command(
            &schema,
            28,
            "key_strict_fifo_index",
            "job_common",
            command
        ));
        assert!(!is_known_command(
            &schema,
            28,
            "key_strict_fifo_index",
            "job_common",
            command.trim()
        ));
        let partition = format!("j{}", "0".repeat(56));
        assert!(!is_known_command(
            &schema,
            28,
            "key_strict_fifo_index",
            &partition,
            command
        ));
    }
}

#[cfg(test)]
mod rollback_tests {
    use super::*;
    use crate::domain::defaults::SCHEMA_VERSION;

    #[test]
    fn every_version_after_the_oldest_can_be_rolled_back() {
        let schema = SchemaName::default();
        assert!(
            (oldest_supported() + 1..=SCHEMA_VERSION)
                .all(|version| rollback(&schema, version).is_some())
        );
        assert!(rollback(&schema, oldest_supported()).is_none());
    }

    #[test]
    fn a_rollback_asserts_the_version_and_lands_on_the_previous_one() {
        let sql = rollback(&SchemaName::default(), 49).unwrap();
        assert!(sql.contains("SELECT version::int/(version::int-48) from pgboss.version"));
        assert!(
            sql.contains("DELETE FROM pgboss.bam WHERE version = 49 AND status <> 'completed'")
        );
        assert!(sql.contains("DROP INDEX IF EXISTS pgboss.job_i18"));
        assert!(sql.ends_with("UPDATE pgboss.version SET version = '48';\nCOMMIT;"));
        assert!(
            !rollback(&SchemaName::default(), 48)
                .unwrap()
                .contains("DELETE FROM pgboss.bam")
        );
    }

    #[test]
    fn an_inline_plan_builds_indexes_after_the_transaction() {
        let partitions = [
            Partition {
                table: format!("j{}", "a".repeat(56)),
                policy: QueuePolicy::Standard,
            },
            Partition {
                table: format!("j{}", "b".repeat(56)),
                policy: QueuePolicy::KeyStrictFifo,
            },
        ];
        let plan = plan_inline(&SchemaName::default(), 37, &partitions).unwrap();
        assert!(!plan.transactional.contains("job_table_run_async"));
        let fifo: Vec<&String> = plan
            .concurrent
            .iter()
            .filter(|c| c.contains("command: key_strict_fifo_head_index"))
            .collect();
        assert_eq!(fifo.len(), 2);
        assert!(fifo[1].contains(&format!("j{}_i10", "b".repeat(56))));
        assert!(
            plan.concurrent
                .iter()
                .filter(|c| c.contains("\nCREATE"))
                .all(|c| c.contains("CONCURRENTLY IF NOT EXISTS"))
        );
        assert!(
            plan.concurrent
                .iter()
                .filter(|c| c.contains("\nDROP"))
                .all(|c| c.contains("DROP INDEX CONCURRENTLY IF EXISTS"))
        );
        assert!(plan.script().ends_with(';'));
    }
}

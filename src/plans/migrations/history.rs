//! Function definitions as they stood at an older schema version, which a rollback reinstates.
//!
//! `create_queue` changed in many versions, but only ever by adding a column to its insert or by
//! adding, reshaping or dropping one of the objects it builds on a new partition. So each version's
//! definition is assembled from the pieces that were live at that version rather than kept whole.

use std::ops::Range;

use crate::{
    domain::{JobState, QueuePolicy, SchemaName, defaults},
    plans::job_table::{
        BASE_JOB_TABLE, COMMON_JOB_TABLE, DEAD_LETTER_FOREIGN_KEY, KEY_STRICT_FIFO_CHECK,
        QUEUE_FOREIGN_KEY, QUEUE_NAME_CHECK,
    },
};

/// The version from which `create_queue` builds partition objects through `job_table_format`;
/// before it, each statement was a `format()` of its own.
const JOB_TABLE_FORMAT_SINCE: i32 = 27;
/// The version from which the queue timestamps come from the schema clock, `job_now()`.
const SCHEMA_CLOCK_SINCE: i32 = 42;

/// Something that was part of a definition for a range of versions.
struct Era<T> {
    live: Range<i32>,
    item: T,
}

impl<T> Era<T> {
    const fn since(version: i32, item: T) -> Self {
        Self {
            live: version..i32::MAX,
            item,
        }
    }

    const fn between(live: Range<i32>, item: T) -> Self {
        Self { live, item }
    }
}

fn live_at<T>(eras: &[Era<T>], version: i32) -> impl Iterator<Item = &T> {
    eras.iter()
        .filter(move |era| era.live.contains(&version))
        .map(|era| &era.item)
}

/// A queue column `create_queue` sets, and the expression it sets it from.
type Column = (&'static str, fn(&SchemaName) -> String);

static INSERTED_COLUMNS: [Era<Column>; 4] = [
    Era::since(
        30,
        ("heartbeat_seconds", |_| {
            "(options->>'heartbeatSeconds')::int".into()
        }),
    ),
    Era::since(
        32,
        ("notify", |_| {
            "COALESCE((options->>'notify')::bool, false)".into()
        }),
    ),
    Era::since(
        SCHEMA_CLOCK_SINCE,
        ("created_on", |schema| {
            format!("{schema}.job_now()")
        }),
    ),
    Era::since(
        SCHEMA_CLOCK_SINCE,
        ("updated_on", |schema| {
            format!("{schema}.job_now()")
        }),
    ),
];

/// A statement run against every new partition, written for the base job table.
type Statement = fn(&SchemaName) -> String;

static SHARED_OBJECTS: [Era<Statement>; 17] = [
    Era::since(26, |schema| {
        format!("ALTER TABLE {schema}.{BASE_JOB_TABLE} ADD PRIMARY KEY (name, id)")
    }),
    Era::since(26, |schema| {
        foreign_key(schema, QUEUE_FOREIGN_KEY, "name")
    }),
    Era::since(26, |schema| {
        foreign_key(
            schema,
            DEAD_LETTER_FOREIGN_KEY,
            "dead_letter",
        )
    }),
    Era::between(26..31, |schema| {
        format!(
            "CREATE INDEX job_i5 ON {schema}.{BASE_JOB_TABLE} (name, start_after) INCLUDE (priority, created_on, id) WHERE state < '{}'",
            JobState::Active
        )
    }),
    Era::between(31..33, |schema| {
        format!(
            "CREATE INDEX job_i5 ON {schema}.{BASE_JOB_TABLE} (name, start_after) INCLUDE (priority, created_on, id) WHERE state < '{}' AND NOT blocked",
            JobState::Active
        )
    }),
    Era::between(33..40, |schema| {
        format!(
            "CREATE INDEX job_i5 ON {schema}.{BASE_JOB_TABLE} (name, start_after) WHERE state < '{}' AND NOT blocked",
            JobState::Active
        )
    }),
    Era::since(40, |schema| {
        format!(
            "CREATE INDEX job_i11 ON {schema}.{BASE_JOB_TABLE} (name, priority DESC, created_on, start_after) WHERE state < '{}' AND NOT blocked",
            JobState::Active
        )
    }),
    Era::since(26, |schema| {
        format!(
            "CREATE UNIQUE INDEX job_i4 ON {schema}.{BASE_JOB_TABLE} (name, singleton_on, COALESCE(singleton_key, '')) WHERE state <> '{}' AND singleton_on IS NOT NULL",
            JobState::Cancelled
        )
    }),
    Era::since(27, |schema| {
        format!(
            "CREATE INDEX job_i7 ON {schema}.{BASE_JOB_TABLE} (name, group_id) WHERE state = '{}' AND group_id IS NOT NULL",
            JobState::Active
        )
    }),
    Era::since(33, |schema| {
        format!(
            "CREATE INDEX job_i9 ON {schema}.{BASE_JOB_TABLE} (name, id) WHERE blocking AND state = '{}'",
            JobState::Completed
        )
    }),
    Era::since(43, |schema| {
        format!(
            "CREATE INDEX job_i12 ON {schema}.{BASE_JOB_TABLE} (source_root_id) WHERE source_root_id IS NOT NULL"
        )
    }),
    Era::since(45, |schema| {
        format!(
            "CREATE UNIQUE INDEX job_i13 ON {schema}.{BASE_JOB_TABLE} (name, singleton_key) WHERE state = '{}' AND upsert_by_key",
            JobState::Created
        )
    }),
    Era::since(46, |schema| {
        format!(
            "CREATE INDEX job_i14 ON {schema}.{BASE_JOB_TABLE} (name, state, blocked, start_after) WHERE state IN ('{}', '{}', '{}', '{}')",
            JobState::Created,
            JobState::Retry,
            JobState::Active,
            JobState::Failed
        )
    }),
    Era::since(46, |schema| {
        format!("CREATE INDEX job_i15 ON {schema}.{BASE_JOB_TABLE} (name, created_on)")
    }),
    Era::since(46, |schema| {
        format!(
            "CREATE INDEX job_i16 ON {schema}.{BASE_JOB_TABLE} (name, completed_on) WHERE completed_on IS NOT NULL"
        )
    }),
    Era::since(46, |schema| {
        format!(
            "CREATE INDEX job_i17 ON {schema}.{BASE_JOB_TABLE} (name, singleton_key, created_on) WHERE state < '{}' AND singleton_key IS NOT NULL",
            JobState::Active
        )
    }),
    Era::since(49, |schema| {
        format!(
            "CREATE INDEX job_i18 ON {schema}.{BASE_JOB_TABLE} (name, group_id, priority DESC, created_on, start_after) WHERE state < '{}' AND NOT blocked AND group_id IS NOT NULL",
            JobState::Active
        )
    }),
];

/// What a partition of a queue with a given policy gets on top of the shared objects.
static POLICY_OBJECTS: [Era<(QueuePolicy, Statement)>; 7] = [
    Era::since(
        26,
        (QueuePolicy::Short, |schema| {
            format!(
                "CREATE UNIQUE INDEX job_i1 ON {schema}.{BASE_JOB_TABLE} (name, COALESCE(singleton_key, '')) WHERE state = '{}' AND policy = '{}'",
                JobState::Created,
                QueuePolicy::Short
            )
        }),
    ),
    Era::since(
        26,
        (QueuePolicy::Singleton, |schema| {
            format!(
                "CREATE UNIQUE INDEX job_i2 ON {schema}.{BASE_JOB_TABLE} (name, COALESCE(singleton_key, '')) WHERE state = '{}' AND policy = '{}'",
                JobState::Active,
                QueuePolicy::Singleton
            )
        }),
    ),
    Era::since(
        26,
        (QueuePolicy::Stately, |schema| {
            format!(
                "CREATE UNIQUE INDEX job_i3 ON {schema}.{BASE_JOB_TABLE} (name, state, COALESCE(singleton_key, '')) WHERE state <= '{}' AND policy = '{}'",
                JobState::Active,
                QueuePolicy::Stately
            )
        }),
    ),
    Era::since(
        26,
        (QueuePolicy::Exclusive, |schema| {
            format!(
                "CREATE UNIQUE INDEX job_i6 ON {schema}.{BASE_JOB_TABLE} (name, COALESCE(singleton_key, '')) WHERE state <= '{}' AND policy = '{}'",
                JobState::Active,
                QueuePolicy::Exclusive
            )
        }),
    ),
    Era::since(
        28,
        (QueuePolicy::KeyStrictFifo, |schema| {
            format!(
                "CREATE UNIQUE INDEX job_i8 ON {schema}.{BASE_JOB_TABLE} (name, singleton_key) WHERE state IN ('{}', '{}', '{}') AND policy = '{}'",
                JobState::Active,
                JobState::Retry,
                JobState::Failed,
                QueuePolicy::KeyStrictFifo
            )
        }),
    ),
    Era::since(
        38,
        (QueuePolicy::KeyStrictFifo, |schema| {
            format!(
                "CREATE INDEX job_i10 ON {schema}.{BASE_JOB_TABLE} (name, singleton_key, state DESC, created_on, id) INCLUDE (start_after) WHERE state < '{}' AND NOT blocked AND policy = '{}'",
                JobState::Active,
                QueuePolicy::KeyStrictFifo
            )
        }),
    ),
    Era::since(
        28,
        (QueuePolicy::KeyStrictFifo, |schema| {
            format!(
                "ALTER TABLE {schema}.{BASE_JOB_TABLE} ADD CONSTRAINT {KEY_STRICT_FIFO_CHECK} CHECK (NOT (policy = '{}' AND singleton_key IS NULL))",
                QueuePolicy::KeyStrictFifo
            )
        }),
    ),
];

fn foreign_key(schema: &SchemaName, constraint: &str, column: &str) -> String {
    format!(
        "ALTER TABLE {schema}.{BASE_JOB_TABLE} ADD CONSTRAINT {constraint} FOREIGN KEY ({column}) REFERENCES {schema}.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED"
    )
}

/// How `create_queue` runs one base-table statement against the new partition at `version`.
fn execute(schema: &SchemaName, version: i32, statement: &str) -> String {
    if version >= JOB_TABLE_FORMAT_SINCE {
        format!("EXECUTE {schema}.job_table_format($cmd${statement}$cmd$, tablename);")
    } else {
        let partition = statement
            .replace(
                &format!("{schema}.{BASE_JOB_TABLE} "),
                &format!("{schema}.%1$I "),
            )
            .replace(
                &format!("INDEX {BASE_JOB_TABLE}_i"),
                "INDEX %1$s_i",
            )
            .replace('\'', "''");
        format!("EXECUTE format('{partition}', tablename);")
    }
}

/// `create_queue` as schema `version` defined it.
pub(super) fn create_queue(schema: &SchemaName, version: i32) -> String {
    let base_columns: [Column; 13] = [
        ("name", |_| "queue_name".into()),
        ("policy", |_| {
            "options->>'policy'".into()
        }),
        ("retry_limit", |_| {
            format!(
                "COALESCE((options->>'retryLimit')::int, {})",
                defaults::RETRY_LIMIT
            )
        }),
        ("retry_delay", |_| {
            format!(
                "COALESCE((options->>'retryDelay')::int, {})",
                defaults::RETRY_DELAY_SECONDS
            )
        }),
        ("retry_backoff", |_| {
            "COALESCE((options->>'retryBackoff')::bool, false)".into()
        }),
        ("retry_delay_max", |_| {
            "(options->>'retryDelayMax')::int".into()
        }),
        ("expire_seconds", |_| {
            format!(
                "COALESCE((options->>'expireInSeconds')::int, {})",
                defaults::EXPIRE_SECONDS
            )
        }),
        ("retention_seconds", |_| {
            format!(
                "COALESCE((options->>'retentionSeconds')::int, {})",
                defaults::RETENTION_SECONDS
            )
        }),
        ("deletion_seconds", |_| {
            format!(
                "COALESCE((options->>'deleteAfterSeconds')::int, {})",
                defaults::DELETION_SECONDS
            )
        }),
        ("warning_queued", |_| {
            format!(
                "COALESCE((options->>'warningQueueSize')::int, {})",
                defaults::WARNING_QUEUE_SIZE
            )
        }),
        ("dead_letter", |_| {
            "options->>'deadLetter'".into()
        }),
        ("partition", |_| {
            "COALESCE((options->>'partition')::bool, false)".into()
        }),
        ("table_name", |_| "tablename".into()),
    ];
    let columns: Vec<&Column> = base_columns
        .iter()
        .chain(live_at(&INSERTED_COLUMNS, version))
        .collect();
    let names = columns
        .iter()
        .map(|(name, _)| *name)
        .collect::<Vec<_>>()
        .join(",\n          ");
    let values = columns
        .iter()
        .map(|(_, value)| value(schema))
        .collect::<Vec<_>>()
        .join(",\n          ");
    let shared = live_at(&SHARED_OBJECTS, version)
        .map(|statement| {
            format!(
                "      {}",
                execute(schema, version, &statement(schema))
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    let policies = policy_branches(schema, version);
    format!(
        "CREATE OR REPLACE FUNCTION {schema}.create_queue(queue_name text, options jsonb)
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
          {names}
        )
        VALUES (
          {values}
        )
        ON CONFLICT DO NOTHING
        RETURNING created_on
      )
      SELECT created_on into queue_created_on from q;

      IF queue_created_on IS NULL OR options->>'partition' IS DISTINCT FROM 'true' THEN
        RETURN;
      END IF;

      EXECUTE format('CREATE TABLE {schema}.%I (LIKE {schema}.{BASE_JOB_TABLE} INCLUDING DEFAULTS)', tablename);

{shared}

{policies}
      END IF;

      EXECUTE format('ALTER TABLE {schema}.%I ADD CONSTRAINT {QUEUE_NAME_CHECK} CHECK (name=%L)', tablename, queue_name);
      EXECUTE format('ALTER TABLE {schema}.{BASE_JOB_TABLE} ATTACH PARTITION {schema}.%I FOR VALUES IN (%L)', tablename, queue_name);
    END;
    $$
    LANGUAGE plpgsql"
    )
}

/// The `IF ... ELSIF ...` over the policies that had partition objects at `version`.
fn policy_branches(schema: &SchemaName, version: i32) -> String {
    let live: Vec<&(QueuePolicy, Statement)> = live_at(&POLICY_OBJECTS, version).collect();
    QueuePolicy::ALL
        .into_iter()
        .map(|policy| {
            let statements: Vec<String> = live
                .iter()
                .filter(|(owner, _)| *owner == policy)
                .map(|(_, statement)| {
                    format!(
                        "        {}",
                        execute(schema, version, &statement(schema))
                    )
                })
                .collect();
            (policy, statements)
        })
        .filter(|(_, statements)| !statements.is_empty())
        .enumerate()
        .map(|(position, (policy, statements))| {
            let keyword = if position == 0 { "IF" } else { "ELSIF" };
            format!(
                "      {keyword} options->>'policy' = '{policy}' THEN\n{}",
                statements.join("\n")
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// `job_table_format` before version 37, which matched `.job` and `job_i` as plain substrings.
pub(super) fn job_table_format_v36(schema: &SchemaName) -> String {
    format!(
        "CREATE OR REPLACE FUNCTION {schema}.job_table_format(command text, table_name text)
    RETURNS text AS
    $$
      SELECT format(
        replace(
          replace(command, '.{BASE_JOB_TABLE}', '.%1$I'),
          '{BASE_JOB_TABLE}_i', '%1$s_i'
        ),
        table_name
      );
    $$
    LANGUAGE sql IMMUTABLE"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plans::{install::create_queue_function, migrations::snapshots::or_replace};

    fn tokens(sql: &str) -> String {
        sql.split_whitespace().collect::<Vec<_>>().join(" ")
    }

    #[test]
    fn the_latest_definition_is_the_one_install_creates() {
        let schema = SchemaName::default();
        assert_eq!(
            tokens(&create_queue(
                &schema,
                defaults::SCHEMA_VERSION
            )),
            tokens(&or_replace(create_queue_function(
                &schema
            )))
        );
    }

    #[test]
    fn version_26_formats_each_statement_itself() {
        let sql = create_queue(&SchemaName::default(), 26);
        assert!(sql.contains(
            "EXECUTE format('CREATE UNIQUE INDEX %1$s_i4 ON pgboss.%1$I (name, singleton_on, COALESCE(singleton_key, '''')) WHERE state <> ''cancelled'' AND singleton_on IS NOT NULL', tablename);"
        ));
        assert!(!sql.contains("job_table_format"));
        assert!(!sql.contains("key_strict_fifo"));
    }

    #[test]
    fn columns_and_indexes_follow_the_version() {
        let schema = SchemaName::default();
        let at_31 = create_queue(&schema, 31);
        assert!(at_31.contains("heartbeat_seconds") && !at_31.contains("notify"));
        assert!(at_31.contains("job_i5") && !at_31.contains("job_i11"));
        let at_40 = create_queue(&schema, 40);
        assert!(at_40.contains("job_i11") && !at_40.contains("job_i5 "));
        assert!(!at_40.contains("job_now()"));
        assert!(create_queue(&schema, 42).contains("pgboss.job_now()"));
    }
}

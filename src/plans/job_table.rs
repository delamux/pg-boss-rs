use crate::domain::{JobState, QueuePolicy, SchemaName};

pub(crate) const BASE_JOB_TABLE: &str = "job";
pub(crate) const COMMON_JOB_TABLE: &str = "job_common";
pub(crate) const QUEUE_FOREIGN_KEY: &str = "q_fkey";
pub(crate) const DEAD_LETTER_FOREIGN_KEY: &str = "dlq_fkey";
pub(crate) const QUEUE_NAME_CHECK: &str = "cjc";
pub(crate) const KEY_STRICT_FIFO_CHECK: &str = "job_key_strict_fifo_singleton_key_check";

const SINGLETON_KEY_OR_EMPTY: &str = "COALESCE(singleton_key, '')";

struct JobIndex {
    name: &'static str,
    unique: bool,
    columns: String,
    include: Option<&'static str>,
    predicate: Option<String>,
}

impl JobIndex {
    fn render(&self, schema: &SchemaName) -> String {
        let unique = if self.unique { "UNIQUE " } else { "" };
        let include = self
            .include
            .map(|columns| format!(" INCLUDE ({columns})"))
            .unwrap_or_default();
        let predicate = self
            .predicate
            .as_ref()
            .map(|condition| format!(" WHERE {condition}"))
            .unwrap_or_default();
        format!(
            "CREATE {unique}INDEX {name} ON {schema}.{BASE_JOB_TABLE} ({columns}){include}{predicate}",
            name = self.name,
            columns = self.columns
        )
    }
}

pub(crate) fn primary_key(schema: &SchemaName) -> String {
    format!("ALTER TABLE {schema}.{BASE_JOB_TABLE} ADD PRIMARY KEY (name, id)")
}

pub(crate) fn foreign_keys(schema: &SchemaName) -> Vec<String> {
    [(QUEUE_FOREIGN_KEY, "name"), (DEAD_LETTER_FOREIGN_KEY, "dead_letter")]
        .into_iter()
        .map(|(constraint, column)| {
            format!(
                "ALTER TABLE {schema}.{BASE_JOB_TABLE} ADD CONSTRAINT {constraint} FOREIGN KEY ({column}) REFERENCES {schema}.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED"
            )
        })
        .collect()
}

pub(crate) fn policy_objects(schema: &SchemaName, policy: QueuePolicy) -> Vec<String> {
    let policy_is = format!("policy = '{policy}'");
    let up_to_active = format!("state <= '{}'", JobState::Active);
    let indexes = match policy {
        QueuePolicy::Standard => vec![],
        QueuePolicy::Short => vec![unique_key_index(
            "job_i1",
            false,
            format!(
                "state = '{}' AND {policy_is}",
                JobState::Created
            ),
        )],
        QueuePolicy::Singleton => vec![unique_key_index(
            "job_i2",
            false,
            format!(
                "state = '{}' AND {policy_is}",
                JobState::Active
            ),
        )],
        QueuePolicy::Stately => vec![unique_key_index(
            "job_i3",
            true,
            format!("{up_to_active} AND {policy_is}"),
        )],
        QueuePolicy::Exclusive => vec![unique_key_index(
            "job_i6",
            false,
            format!("{up_to_active} AND {policy_is}"),
        )],
        QueuePolicy::KeyStrictFifo => vec![
            JobIndex {
                name: "job_i8",
                unique: true,
                columns: "name, singleton_key".to_string(),
                include: None,
                predicate: Some(format!(
                    "{} AND {policy_is}",
                    state_in(&[JobState::Active, JobState::Retry, JobState::Failed])
                )),
            },
            JobIndex {
                name: "job_i10",
                unique: false,
                columns: "name, singleton_key, state DESC, created_on, id".to_string(),
                include: Some("start_after"),
                predicate: Some(format!(
                    "state < '{}' AND NOT blocked AND {policy_is}",
                    JobState::Active
                )),
            },
        ],
    };
    let rendered = indexes.iter().map(|index| index.render(schema));
    let checks = (policy == QueuePolicy::KeyStrictFifo).then(|| {
        format!(
            "ALTER TABLE {schema}.{BASE_JOB_TABLE} ADD CONSTRAINT {KEY_STRICT_FIFO_CHECK} CHECK (NOT ({policy_is} AND singleton_key IS NULL))"
        )
    });
    rendered.chain(checks).collect()
}

pub(crate) fn shared_indexes(schema: &SchemaName) -> Vec<String> {
    let waiting = format!(
        "state < '{}' AND NOT blocked",
        JobState::Active
    );
    [
        index(
            "job_i11",
            "name, priority DESC, created_on, start_after",
            Some(waiting.clone()),
        ),
        JobIndex {
            name: "job_i4",
            unique: true,
            columns: format!("name, singleton_on, {SINGLETON_KEY_OR_EMPTY}"),
            include: None,
            predicate: Some(format!(
                "state <> '{}' AND singleton_on IS NOT NULL",
                JobState::Cancelled
            )),
        },
        index(
            "job_i7",
            "name, group_id",
            Some(format!(
                "state = '{}' AND group_id IS NOT NULL",
                JobState::Active
            )),
        ),
        index(
            "job_i9",
            "name, id",
            Some(format!(
                "blocking AND state = '{}'",
                JobState::Completed
            )),
        ),
        index(
            "job_i12",
            "source_root_id",
            Some("source_root_id IS NOT NULL".to_string()),
        ),
        JobIndex {
            name: "job_i13",
            unique: true,
            columns: "name, singleton_key".to_string(),
            include: None,
            predicate: Some(format!(
                "state = '{}' AND upsert_by_key",
                JobState::Created
            )),
        },
        index(
            "job_i14",
            "name, state, blocked, start_after",
            Some(live_states()),
        ),
        index("job_i15", "name, created_on", None),
        index(
            "job_i16",
            "name, completed_on",
            Some("completed_on IS NOT NULL".to_string()),
        ),
        index(
            "job_i17",
            "name, singleton_key, created_on",
            Some(format!(
                "state < '{}' AND singleton_key IS NOT NULL",
                JobState::Active
            )),
        ),
        index(
            "job_i18",
            "name, group_id, priority DESC, created_on, start_after",
            Some(format!(
                "{waiting} AND group_id IS NOT NULL"
            )),
        ),
    ]
    .iter()
    .map(|index| index.render(schema))
    .collect()
}

pub(crate) fn live_states() -> String {
    state_in(&[
        JobState::Created,
        JobState::Retry,
        JobState::Active,
        JobState::Failed,
    ])
}

fn state_in(states: &[JobState]) -> String {
    let quoted = states
        .iter()
        .map(|state| format!("'{state}'"))
        .collect::<Vec<_>>()
        .join(", ");
    format!("state IN ({quoted})")
}

fn index(name: &'static str, columns: &str, predicate: Option<String>) -> JobIndex {
    JobIndex {
        name,
        unique: false,
        columns: columns.to_string(),
        include: None,
        predicate,
    }
}

fn unique_key_index(name: &'static str, per_state: bool, predicate: String) -> JobIndex {
    let state = if per_state { "state, " } else { "" };
    JobIndex {
        name,
        unique: true,
        columns: format!("name, {state}{SINGLETON_KEY_OR_EMPTY}"),
        include: None,
        predicate: Some(predicate),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema() -> SchemaName {
        SchemaName::default()
    }

    #[test]
    fn standard_policy_needs_no_objects() {
        assert!(policy_objects(&schema(), QueuePolicy::Standard).is_empty());
    }

    #[test]
    fn short_policy_is_a_unique_index_on_created_jobs() {
        assert_eq!(
            policy_objects(&schema(), QueuePolicy::Short),
            vec![
                "CREATE UNIQUE INDEX job_i1 ON pgboss.job (name, COALESCE(singleton_key, '')) WHERE state = 'created' AND policy = 'short'"
            ]
        );
    }

    #[test]
    fn key_strict_fifo_adds_two_indexes_and_a_check() {
        let objects = policy_objects(&schema(), QueuePolicy::KeyStrictFifo);
        assert_eq!(objects.len(), 3);
        assert!(objects[2].contains(KEY_STRICT_FIFO_CHECK));
    }

    #[test]
    fn shared_indexes_cover_eleven_indexes() {
        assert_eq!(shared_indexes(&schema()).len(), 11);
    }
}

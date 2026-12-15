use std::collections::{BTreeMap, BTreeSet};

/// An index, by name and the table it belongs to.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct IndexRef {
    /// Index name, unqualified.
    pub name: String,
    /// Table the index is on.
    pub table: String,
}

/// An expected index that exists but cannot be used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidIndex {
    /// The index.
    pub index: IndexRef,
    /// Whether an async (BAM) command is still building it.
    pub building: bool,
}

/// An object whose definition differs from the one pg-boss creates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefinitionMismatch {
    /// Object name; for functions, the name with its argument types.
    pub name: String,
    /// Definition pg-boss creates.
    pub expected: String,
    /// Definition found.
    pub actual: String,
}

/// A column property that differs from the one pg-boss creates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnMismatch<T> {
    /// Column name.
    pub column: String,
    /// Value pg-boss creates.
    pub expected: T,
    /// Value found.
    pub actual: T,
}

/// Column differences of one table.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TableColumnDrift {
    /// Table name.
    pub table: String,
    /// Columns pg-boss creates that are gone.
    pub missing_columns: Vec<String>,
    /// Columns found that pg-boss does not create.
    pub unexpected_columns: Vec<String>,
    /// Columns whose default expression differs; `None` is no default.
    pub default_mismatches: Vec<ColumnMismatch<Option<String>>>,
    /// Columns whose type differs.
    pub type_mismatches: Vec<ColumnMismatch<String>>,
    /// Columns whose NOT NULL differs.
    pub nullability_mismatches: Vec<ColumnMismatch<bool>>,
}

impl TableColumnDrift {
    fn is_empty(&self) -> bool {
        self.missing_columns.is_empty()
            && self.unexpected_columns.is_empty()
            && self.default_mismatches.is_empty()
            && self.type_mismatches.is_empty()
            && self.nullability_mismatches.is_empty()
    }
}

/// Constraint differences of one table, compared by definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConstraintDrift {
    /// Table name.
    pub table: String,
    /// Constraint definitions pg-boss creates that are gone.
    pub missing_constraints: Vec<String>,
    /// Constraint definitions found that pg-boss does not create.
    pub unexpected_constraints: Vec<String>,
}

/// A table attached to a different partitioned parent, or with different bounds, than expected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionDrift {
    /// Partition table name.
    pub table: String,
    /// Expected `parent bound`, `None` when it should stand alone.
    pub expected: Option<String>,
    /// Found `parent bound`, `None` when it is detached.
    pub actual: Option<String>,
}

/// The job state enum, when its labels differ.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnumDrift {
    /// Enum type name.
    pub name: String,
    /// Labels pg-boss creates, in order.
    pub expected: Vec<String>,
    /// Labels found, in order.
    pub actual: Vec<String>,
}

/// How the installed schema differs from the one this crate creates. Every list is empty when
/// nothing drifted.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SchemaDriftReport {
    /// Tables pg-boss creates that are gone.
    pub missing_tables: Vec<String>,
    /// Indexes pg-boss creates that are gone.
    pub missing_indexes: Vec<IndexRef>,
    /// Missing indexes an async (BAM) command is still building; not drift.
    pub building_indexes: Vec<IndexRef>,
    /// Indexes that exist but are invalid.
    pub invalid_indexes: Vec<InvalidIndex>,
    /// Standalone indexes on pg-boss tables that pg-boss does not create; reported, not drift.
    pub extra_indexes: Vec<IndexRef>,
    /// Indexes whose definition differs.
    pub mismatched_indexes: Vec<DefinitionMismatch>,
    /// Functions pg-boss creates that are gone.
    pub missing_functions: Vec<String>,
    /// Functions whose definition differs.
    pub mismatched_functions: Vec<DefinitionMismatch>,
    /// Column differences, per table.
    pub column_drift: Vec<TableColumnDrift>,
    /// Constraint differences, per table.
    pub constraint_drift: Vec<ConstraintDrift>,
    /// Partition attachment differences.
    pub partition_drift: Vec<PartitionDrift>,
    /// Job state enum differences.
    pub enum_drift: Option<EnumDrift>,
}

impl SchemaDriftReport {
    /// Whether the schema matches. Extra and still-building indexes do not count as drift.
    pub fn is_ok(&self) -> bool {
        self.missing_tables.is_empty()
            && self.missing_indexes.is_empty()
            && self.invalid_indexes.is_empty()
            && self.mismatched_indexes.is_empty()
            && self.missing_functions.is_empty()
            && self.mismatched_functions.is_empty()
            && self.column_drift.is_empty()
            && self.constraint_drift.is_empty()
            && self.partition_drift.is_empty()
            && self.enum_drift.is_none()
    }
}

/// A column as the catalog describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ColumnShape {
    pub(crate) data_type: String,
    pub(crate) not_null: bool,
    pub(crate) default: Option<String>,
}

/// An index as the catalog describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IndexShape {
    pub(crate) table: String,
    pub(crate) definition: String,
    pub(crate) valid: bool,
    pub(crate) constraint_backed: bool,
}

/// The objects of one pg-boss schema, with every definition written for the same schema name.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Catalog {
    pub(crate) tables: BTreeSet<String>,
    /// Keyed by table, then column.
    pub(crate) columns: BTreeMap<String, BTreeMap<String, ColumnShape>>,
    pub(crate) indexes: BTreeMap<String, IndexShape>,
    /// Constraint definitions, keyed by table.
    pub(crate) constraints: BTreeMap<String, BTreeSet<String>>,
    /// Definitions keyed by `name(argument types)`.
    pub(crate) functions: BTreeMap<String, String>,
    /// `parent bound`, keyed by partition table.
    pub(crate) partitions: BTreeMap<String, String>,
    pub(crate) job_states: Vec<String>,
}

/// Name of the enum the drift check compares.
pub(crate) const JOB_STATE_ENUM: &str = "job_state";

/// Compares a live catalog against the expected one. `building` names indexes an async command is
/// still creating.
pub(crate) fn compare(
    expected: &Catalog,
    live: &Catalog,
    building: &BTreeSet<String>,
) -> SchemaDriftReport {
    let index_ref = |name: &str, shape: &IndexShape| IndexRef {
        name: name.to_string(),
        table: shape.table.clone(),
    };
    let (building_indexes, missing_indexes): (Vec<IndexRef>, Vec<IndexRef>) = expected
        .indexes
        .iter()
        .filter(|(name, _)| !live.indexes.contains_key(*name))
        .map(|(name, shape)| index_ref(name, shape))
        .partition(|index| building.contains(&index.name));
    let present: Vec<(&String, &IndexShape, &IndexShape)> = expected
        .indexes
        .iter()
        .filter_map(|(name, wanted)| live.indexes.get(name).map(|found| (name, wanted, found)))
        .collect();

    SchemaDriftReport {
        missing_tables: expected.tables.difference(&live.tables).cloned().collect(),
        missing_indexes,
        building_indexes,
        invalid_indexes: present
            .iter()
            .filter(|(_, _, found)| !found.valid)
            .map(|(name, wanted, _)| InvalidIndex {
                index: index_ref(name, wanted),
                building: building.contains(*name),
            })
            .collect(),
        extra_indexes: live
            .indexes
            .iter()
            .filter(|(name, shape)| {
                expected.tables.contains(&shape.table)
                    && !shape.constraint_backed
                    && !expected.indexes.contains_key(*name)
            })
            .map(|(name, shape)| index_ref(name, shape))
            .collect(),
        mismatched_indexes: present
            .iter()
            .filter(|(_, wanted, found)| found.valid && wanted.definition != found.definition)
            .map(
                |(name, wanted, found)| DefinitionMismatch {
                    name: name.to_string(),
                    expected: wanted.definition.clone(),
                    actual: found.definition.clone(),
                },
            )
            .collect(),
        missing_functions: expected
            .functions
            .keys()
            .filter(|name| !live.functions.contains_key(*name))
            .cloned()
            .collect(),
        mismatched_functions: mismatches(&expected.functions, &live.functions),
        column_drift: expected
            .columns
            .iter()
            .filter_map(|(table, wanted)| {
                live.columns
                    .get(table)
                    .map(|found| column_drift(table, wanted, found))
            })
            .filter(|drift| !drift.is_empty())
            .collect(),
        constraint_drift: expected
            .constraints
            .iter()
            .filter_map(|(table, wanted)| {
                live.constraints.get(table).map(|found| ConstraintDrift {
                    table: table.clone(),
                    missing_constraints: wanted.difference(found).cloned().collect(),
                    unexpected_constraints: found.difference(wanted).cloned().collect(),
                })
            })
            .filter(|drift| {
                !drift.missing_constraints.is_empty() || !drift.unexpected_constraints.is_empty()
            })
            .collect(),
        partition_drift: partition_drift(expected, live),
        enum_drift: Some(&live.job_states)
            .filter(|actual| !actual.is_empty() && **actual != expected.job_states)
            .map(|actual| EnumDrift {
                name: JOB_STATE_ENUM.to_string(),
                expected: expected.job_states.clone(),
                actual: actual.clone(),
            }),
    }
}

fn mismatches(
    expected: &BTreeMap<String, String>,
    live: &BTreeMap<String, String>,
) -> Vec<DefinitionMismatch> {
    expected
        .iter()
        .filter_map(|(name, wanted)| {
            live.get(name)
                .filter(|found| normalize_whitespace(found) != normalize_whitespace(wanted))
                .map(|found| DefinitionMismatch {
                    name: name.clone(),
                    expected: wanted.clone(),
                    actual: found.clone(),
                })
        })
        .collect()
}

// Spacing around punctuation is layout too: pg-boss and this crate lay out the same function
// bodies on different lines.
fn normalize_whitespace(text: &str) -> String {
    let spaced = text.split_whitespace().collect::<Vec<_>>().join(" ");
    TIGHT_PUNCTUATION.iter().fold(spaced, |text, mark| {
        text.replace(&format!(" {mark}"), mark)
            .replace(&format!("{mark} "), mark)
    })
}

const TIGHT_PUNCTUATION: [&str; 3] = ["(", ")", ","];

fn column_drift(
    table: &str,
    expected: &BTreeMap<String, ColumnShape>,
    live: &BTreeMap<String, ColumnShape>,
) -> TableColumnDrift {
    let pairs: Vec<(&String, &ColumnShape, &ColumnShape)> = expected
        .iter()
        .filter_map(|(column, wanted)| live.get(column).map(|found| (column, wanted, found)))
        .collect();
    TableColumnDrift {
        table: table.to_string(),
        missing_columns: expected
            .keys()
            .filter(|column| !live.contains_key(*column))
            .cloned()
            .collect(),
        unexpected_columns: live
            .keys()
            .filter(|column| !expected.contains_key(*column))
            .cloned()
            .collect(),
        default_mismatches: differing(&pairs, |shape| shape.default.clone()),
        type_mismatches: differing(&pairs, |shape| shape.data_type.clone()),
        nullability_mismatches: differing(&pairs, |shape| shape.not_null),
    }
}

/// Columns of both sides whose `property` differs.
fn differing<T: PartialEq>(
    pairs: &[(&String, &ColumnShape, &ColumnShape)],
    property: impl Fn(&ColumnShape) -> T,
) -> Vec<ColumnMismatch<T>> {
    pairs
        .iter()
        .filter(|(_, wanted, found)| property(wanted) != property(found))
        .map(
            |(column, wanted, found)| ColumnMismatch {
                column: column.to_string(),
                expected: property(wanted),
                actual: property(found),
            },
        )
        .collect()
}

fn partition_drift(expected: &Catalog, live: &Catalog) -> Vec<PartitionDrift> {
    expected
        .partitions
        .keys()
        .chain(live.partitions.keys())
        .filter(|table| expected.tables.contains(*table) && live.tables.contains(*table))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|table| PartitionDrift {
            table: table.clone(),
            expected: expected.partitions.get(table).cloned(),
            actual: live.partitions.get(table).cloned(),
        })
        .filter(|drift| drift.expected != drift.actual)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn index(table: &str, definition: &str) -> IndexShape {
        IndexShape {
            table: table.into(),
            definition: definition.into(),
            valid: true,
            constraint_backed: false,
        }
    }

    fn column(data_type: &str, default: Option<&str>) -> ColumnShape {
        ColumnShape {
            data_type: data_type.into(),
            not_null: true,
            default: default.map(String::from),
        }
    }

    fn sample() -> Catalog {
        Catalog {
            tables: ["job".to_string(), "queue".to_string()].into(),
            columns: [(
                "queue".to_string(),
                [
                    ("name".to_string(), column("text", None)),
                    (
                        "retry_limit".to_string(),
                        column("integer", Some("2")),
                    ),
                ]
                .into(),
            )]
            .into(),
            indexes: [(
                "job_i1".to_string(),
                index(
                    "job",
                    "CREATE INDEX job_i1 ON s.job (name)",
                ),
            )]
            .into(),
            constraints: [(
                "queue".to_string(),
                ["PRIMARY KEY (name)".to_string()].into(),
            )]
            .into(),
            functions: [(
                "job_now()".to_string(),
                "SELECT now()".to_string(),
            )]
            .into(),
            partitions: [(
                "job_common".to_string(),
                "job DEFAULT".to_string(),
            )]
            .into(),
            job_states: vec!["created".into(), "active".into()],
        }
    }

    #[test]
    fn identical_catalogs_do_not_drift() {
        let report = compare(&sample(), &sample(), &BTreeSet::new());
        assert!(report.is_ok(), "{report:?}");
        assert_eq!(report, SchemaDriftReport::default());
    }

    #[test]
    fn reports_each_kind_of_drift() {
        let expected = sample();
        let mut live = sample();
        live.tables.remove("job");
        live.indexes.clear();
        live.indexes.insert(
            "mine".into(),
            index(
                "queue",
                "CREATE INDEX mine ON s.queue (policy)",
            ),
        );
        if let Some(columns) = live.columns.get_mut("queue") {
            columns.remove("name");
            columns.insert(
                "retry_limit".into(),
                column("integer", Some("9")),
            );
        }
        live.constraints.insert("queue".into(), BTreeSet::new());
        live.functions.insert("job_now()".into(), "SELECT 1".into());
        live.partitions.clear();
        live.job_states = vec!["active".into()];

        let report = compare(&expected, &live, &BTreeSet::new());
        assert!(!report.is_ok());
        assert_eq!(report.missing_tables, vec!["job"]);
        assert_eq!(report.missing_indexes[0].name, "job_i1");
        assert_eq!(report.extra_indexes[0].name, "mine");
        assert_eq!(
            report.column_drift[0].missing_columns,
            vec!["name"]
        );
        assert_eq!(
            report.column_drift[0].default_mismatches[0]
                .actual
                .as_deref(),
            Some("9")
        );
        assert_eq!(
            report.constraint_drift[0].missing_constraints,
            vec!["PRIMARY KEY (name)"]
        );
        assert_eq!(
            report.mismatched_functions[0].name,
            "job_now()"
        );
        assert!(report.enum_drift.is_some());
        assert!(
            report.partition_drift.is_empty(),
            "the detached table is also missing"
        );
    }

    #[test]
    fn a_function_laid_out_on_other_lines_is_not_a_mismatch() {
        let mut expected = sample();
        let mut live = sample();
        expected.functions.insert(
            "job_now()".to_string(),
            "INSERT INTO bam (name, version) VALUES (command_name, version);".to_string(),
        );
        live.functions.insert(
            "job_now()".to_string(),
            "INSERT INTO bam (name, version)\n  VALUES (\n    command_name,\n    version\n  );"
                .to_string(),
        );
        let report = compare(&expected, &live, &BTreeSet::new());
        assert!(report.mismatched_functions.is_empty());
    }

    #[test]
    fn indexes_being_built_are_not_missing() {
        let mut live = sample();
        live.indexes.clear();
        let report = compare(
            &sample(),
            &live,
            &["job_i1".to_string()].into(),
        );
        assert!(report.is_ok());
        assert_eq!(
            report.building_indexes[0].name,
            "job_i1"
        );
    }

    #[test]
    fn whitespace_alone_is_not_a_function_mismatch() {
        let mut live = sample();
        live.functions.insert(
            "job_now()".into(),
            "SELECT\n   now()".into(),
        );
        assert!(compare(&sample(), &live, &BTreeSet::new()).is_ok());
    }
}

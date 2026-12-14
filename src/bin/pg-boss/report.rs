//! The text `doctor` prints for a drift report. Pure, so the layout is tested without a database.

use pg_boss::{IndexBloat, SchemaDriftReport};

const MEGABYTE: i64 = 1024 * 1024;

fn section<T>(
    lines: &mut Vec<String>,
    title: &str,
    items: &[T],
    describe: impl Fn(&T) -> Vec<String>,
) {
    if items.is_empty() {
        return;
    }
    lines.push(format!("\n{title} ({}):", items.len()));
    lines.extend(items.iter().flat_map(describe));
}

/// One bloated index, as `doctor` and `reindex` list it.
pub fn bloat_line(index: &IndexBloat) -> String {
    format!(
        "  {}.{}: {} MB across {} pages, ~{} live entries",
        index.table,
        index.name,
        (index.bytes + MEGABYTE / 2) / MEGABYTE,
        index.pages,
        index.entries.round()
    )
}

/// The informational sections, printed whether or not the schema drifted.
pub fn notices(report: &SchemaDriftReport, bloat: &[IndexBloat]) -> Vec<String> {
    let mut lines = Vec::new();
    section(
        &mut lines,
        "Building (async index build in progress, not yet drift)",
        &report.building_indexes,
        |index| vec![format!("  {}.{}", index.table, index.name)],
    );
    section(
        &mut lines,
        "⚠ INDEX BLOAT (rebuild with \"pg-boss reindex\")",
        bloat,
        |index| {
            std::iter::once(bloat_line(index))
                .chain((!index.owned).then(|| {
                    "    note: the connected role does not own this index and cannot reindex it"
                        .to_string()
                }))
                .collect()
        },
    );
    section(
        &mut lines,
        "⚠ EXTRA INDEXES (present on a managed table but not expected, harmless)",
        &report.extra_indexes,
        |index| vec![format!("  {}.{}", index.table, index.name)],
    );
    lines
}

/// The drift sections; empty when nothing drifted.
pub fn drift(report: &SchemaDriftReport) -> Vec<String> {
    let mut lines = Vec::new();
    section(
        &mut lines,
        "MISSING TABLES (expected but absent)",
        &report.missing_tables,
        |table| vec![format!("  {table}")],
    );
    section(
        &mut lines,
        "MISSING (expected but absent)",
        &report.missing_indexes,
        |index| vec![format!("  {}.{}", index.table, index.name)],
    );
    section(
        &mut lines,
        "INVALID (present but marked invalid, drop and rebuild)",
        &report.invalid_indexes,
        |invalid| {
            vec![format!(
                "  {}.{}",
                invalid.index.table, invalid.index.name
            )]
        },
    );
    section(
        &mut lines,
        "MISMATCHED (definition differs)",
        &report.mismatched_indexes,
        |mismatch| {
            vec![
                format!("  {}", mismatch.name),
                format!("    expected: {}", mismatch.expected),
                format!("    actual:   {}", mismatch.actual),
            ]
        },
    );
    section(
        &mut lines,
        "MISSING FUNCTIONS (expected but absent)",
        &report.missing_functions,
        |name| vec![format!("  {name}")],
    );
    section(
        &mut lines,
        "MISMATCHED FUNCTIONS (body differs)",
        &report.mismatched_functions,
        |mismatch| {
            vec![
                format!("  {}", mismatch.name),
                format!("    expected: {}", mismatch.expected),
                format!("    actual:   {}", mismatch.actual),
            ]
        },
    );
    section(
        &mut lines,
        "COLUMN DRIFT (missing/unexpected columns, or default/type/nullability drift)",
        &report.column_drift,
        |table| {
            let nullability = |not_null: bool| if not_null { "NOT NULL" } else { "nullable" };
            let shown = |default: &Option<String>| default.clone().unwrap_or_else(|| "none".into());
            std::iter::once(format!("  {}", table.table))
                .chain(
                    (!table.missing_columns.is_empty()).then(|| {
                        format!(
                            "    missing:    {}",
                            table.missing_columns.join(", ")
                        )
                    }),
                )
                .chain(
                    (!table.unexpected_columns.is_empty()).then(|| {
                        format!(
                            "    unexpected: {}",
                            table.unexpected_columns.join(", ")
                        )
                    }),
                )
                .chain(
                    table.default_mismatches.iter().map(|d| {
                        format!(
                            "    default {}: expected {}, actual {}",
                            d.column,
                            shown(&d.expected),
                            shown(&d.actual)
                        )
                    }),
                )
                .chain(table.type_mismatches.iter().map(|d| {
                    format!(
                        "    type {}: expected {}, actual {}",
                        d.column, d.expected, d.actual
                    )
                }))
                .chain(
                    table.nullability_mismatches.iter().map(|d| {
                        format!(
                            "    nullability {}: expected {}, actual {}",
                            d.column,
                            nullability(d.expected),
                            nullability(d.actual)
                        )
                    }),
                )
                .collect()
        },
    );
    section(
        &mut lines,
        "CONSTRAINT DRIFT (missing or unexpected constraints)",
        &report.constraint_drift,
        |table| {
            std::iter::once(format!("  {}", table.table))
                .chain(
                    table
                        .missing_constraints
                        .iter()
                        .map(|c| format!("    missing:    {c}")),
                )
                .chain(
                    table
                        .unexpected_constraints
                        .iter()
                        .map(|c| format!("    unexpected: {c}")),
                )
                .collect()
        },
    );
    section(
        &mut lines,
        "PARTITION DRIFT (attachment differs)",
        &report.partition_drift,
        |drift| vec![format!("  {drift:?}")],
    );
    if let Some(drift) = &report.enum_drift {
        lines.push("\nENUM DRIFT (value set/order differs):".into());
        lines.push(format!("  {}", drift.name));
        lines.push(format!(
            "    expected: {}",
            drift.expected.join(", ")
        ));
        lines.push(format!(
            "    actual:   {}",
            drift.actual.join(", ")
        ));
    }
    lines
}

/// Explains a `job_now()` left overridden by a killed test run, and how to restore it.
pub fn clock_override_hint(restore: &str) -> Vec<String> {
    [
        "\n⚠ job_now() carries a test clock override, left behind by a test run that was",
        "  killed before releasing its clock. Time is still correct, but the function no",
        "  longer inlines, so every statement that reads the clock is slower. Restore it",
        "  with \"pg-boss doctor --fix\", or by hand:",
    ]
    .into_iter()
    .map(String::from)
    .chain(
        restore
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(|line| format!("    {line}")),
    )
    .collect()
}

#[cfg(test)]
mod tests {
    use pg_boss::{EnumDrift, IndexRef};

    use super::*;

    #[test]
    fn a_clean_report_has_no_drift_lines() {
        assert!(drift(&SchemaDriftReport::default()).is_empty());
        assert!(notices(&SchemaDriftReport::default(), &[]).is_empty());
    }

    #[test]
    fn sections_are_titled_with_their_count() {
        let report = SchemaDriftReport {
            missing_tables: vec!["queue".into()],
            missing_indexes: vec![IndexRef {
                name: "job_common_i4".into(),
                table: "job_common".into(),
            }],
            enum_drift: Some(EnumDrift {
                name: "job_state".into(),
                expected: vec!["created".into(), "active".into()],
                actual: vec!["created".into()],
            }),
            ..SchemaDriftReport::default()
        };
        let lines = drift(&report);
        assert!(lines.contains(&"\nMISSING TABLES (expected but absent) (1):".to_string()));
        assert!(lines.contains(&"  job_common.job_common_i4".to_string()));
        assert!(lines.contains(&"    expected: created, active".to_string()));
    }

    #[test]
    fn bloat_is_reported_in_megabytes_with_an_ownership_note() {
        let index = IndexBloat {
            name: "job_common_i1".into(),
            table: "job_common".into(),
            pages: 512,
            entries: 10.0,
            bytes: 4 * MEGABYTE,
            owned: false,
        };
        let lines = notices(&SchemaDriftReport::default(), &[index]);
        assert_eq!(
            lines[1],
            "  job_common.job_common_i1: 4 MB across 512 pages, ~10 live entries"
        );
        assert!(lines[2].contains("does not own"));
    }
}

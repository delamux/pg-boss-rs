//! Function definitions as of the latest schema version, which a migration installs over the older
//! ones. A migration chain always ends at the latest version, so only the newest definition of each
//! function is ever needed: the one a fresh install creates.

use crate::{domain::SchemaName, plans::install};

const CREATE_FUNCTION: &str = "CREATE FUNCTION";
const CREATE_OR_REPLACE_FUNCTION: &str = "CREATE OR REPLACE FUNCTION";

/// Turns a `CREATE FUNCTION` into a `CREATE OR REPLACE FUNCTION`, for a function that may exist.
pub(super) fn or_replace(definition: String) -> String {
    definition.replacen(
        CREATE_FUNCTION,
        CREATE_OR_REPLACE_FUNCTION,
        1,
    )
}

pub(super) fn job_table_format(schema: &SchemaName) -> String {
    install::job_table_format_function(schema)
}

pub(super) fn job_table_run(schema: &SchemaName) -> String {
    install::job_table_run_function(schema)
}

pub(super) fn job_table_run_async(schema: &SchemaName) -> String {
    install::job_table_run_async_function(schema)
}

pub(super) fn create_queue(schema: &SchemaName) -> String {
    install::create_queue_function(schema)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn or_replace_rewrites_only_the_leading_keyword() {
        assert_eq!(
            or_replace("CREATE FUNCTION a() CREATE FUNCTION".to_string()),
            "CREATE OR REPLACE FUNCTION a() CREATE FUNCTION"
        );
    }
}

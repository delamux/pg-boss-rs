use std::fmt;

use crate::Error;

const DEFAULT_SCHEMA: &str = "pgboss";
const MAX_BYTES: usize = 50;

/// Postgres schema that holds the pg-boss tables. Defaults to `pgboss`.
///
/// Only lower-case bare identifiers (`[a-z_][a-z0-9_]*`, at most 50 bytes) are accepted, so the
/// name can be written into SQL without quoting and means the same schema to every instance.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SchemaName(String);

impl SchemaName {
    /// The name as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Default for SchemaName {
    fn default() -> Self {
        Self(DEFAULT_SCHEMA.to_string())
    }
}

impl TryFrom<&str> for SchemaName {
    type Error = Error;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Some(value)
            .filter(|candidate| candidate.len() <= MAX_BYTES && is_bare_lower_identifier(candidate))
            .map(|valid| Self(valid.to_string()))
            .ok_or_else(|| Error::InvalidSchemaName(value.to_string()))
    }
}

impl TryFrom<String> for SchemaName {
    type Error = Error;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::try_from(value.as_str())
    }
}

impl fmt::Display for SchemaName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

fn is_bare_lower_identifier(value: &str) -> bool {
    let mut characters = value.chars();
    characters
        .next()
        .is_some_and(|first| first.is_ascii_lowercase() || first == '_')
        && characters.all(|rest| rest.is_ascii_lowercase() || rest.is_ascii_digit() || rest == '_')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_to_pgboss() {
        assert_eq!(SchemaName::default().as_str(), "pgboss");
    }

    #[test]
    fn accepts_lower_case_identifiers() {
        for raw in ["pgboss", "_private", "tenant_42", "a"] {
            assert!(
                SchemaName::try_from(raw).is_ok(),
                "expected '{raw}' to be accepted"
            );
        }
    }

    #[test]
    fn rejects_empty_names() {
        assert!(matches!(
            SchemaName::try_from(""),
            Err(Error::InvalidSchemaName(_))
        ));
    }

    #[test]
    fn rejects_names_that_would_need_quoting() {
        for raw in [
            "1abc",
            "my-schema",
            "MySchema",
            "with space",
            "\"quoted\"",
            "bad'name",
        ] {
            assert!(
                matches!(
                    SchemaName::try_from(raw),
                    Err(Error::InvalidSchemaName(_))
                ),
                "expected '{raw}' to be rejected"
            );
        }
    }

    #[test]
    fn rejects_names_over_fifty_bytes() {
        let at_limit = "a".repeat(MAX_BYTES);
        let over_limit = "a".repeat(MAX_BYTES + 1);
        assert!(SchemaName::try_from(at_limit.as_str()).is_ok());
        assert!(matches!(
            SchemaName::try_from(over_limit.as_str()),
            Err(Error::InvalidSchemaName(_))
        ));
    }
}

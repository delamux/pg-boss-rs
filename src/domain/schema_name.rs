use std::{fmt, str::FromStr};

use crate::Error;

const DEFAULT_SCHEMA: &str = "pgboss";
const MAX_BYTES: usize = 50;
/// Characters that would end the identifier or a literal early, or be read as a `format()`
/// specifier, a dollar quote, a schema separator or an escape in the SQL the name goes into.
const UNSAFE_IN_QUOTES: [char; 6] = ['"', '\'', '%', '$', '.', '\\'];

/// Postgres schema that holds the pg-boss tables. Defaults to `pgboss`.
///
/// Read the way pg-boss reads its `schema` option. A bare name (`[A-Za-z_][A-Za-z0-9_]*`) is
/// folded to lower case by Postgres, so `MySchema` is the schema `myschema`. A double-quoted name
/// (`"My Schema"`) is used verbatim; it may not hold `"`, `'`, `%`, `$`, `.`, `\` or control
/// characters, which would break the SQL it is written into. Either way the schema's own name is
/// at most 50 bytes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SchemaName {
    text: String,
    resolved: String,
}

impl SchemaName {
    /// The name as configured, with quotes that change nothing dropped. pg-boss derives the
    /// NOTIFY channel and the advisory lock keys from this text, so instances that share a schema
    /// must be configured with the same text.
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// The schema's name in the catalog (`pg_namespace.nspname`): a bare name folded to lower
    /// case, a quoted one without its quotes.
    pub fn resolved(&self) -> &str {
        &self.resolved
    }

    fn bare(text: &str) -> Self {
        Self {
            text: text.to_string(),
            resolved: text.to_ascii_lowercase(),
        }
    }
}

impl Default for SchemaName {
    fn default() -> Self {
        Self {
            text: DEFAULT_SCHEMA.to_string(),
            resolved: DEFAULT_SCHEMA.to_string(),
        }
    }
}

impl TryFrom<&str> for SchemaName {
    type Error = Error;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        value.parse()
    }
}

impl FromStr for SchemaName {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let parsed = match unquoted(value) {
            Some(inner) if is_bare_lower_identifier(inner) => Some(Self::bare(inner)),
            Some(inner) => is_safe_quoted(inner).then(|| Self {
                text: value.to_string(),
                resolved: inner.to_string(),
            }),
            None => is_bare_identifier(value).then(|| Self::bare(value)),
        };
        parsed
            .filter(|name| !name.resolved.is_empty() && name.resolved.len() <= MAX_BYTES)
            .ok_or_else(|| Error::InvalidSchemaName(value.to_string()))
    }
}

impl TryFrom<String> for SchemaName {
    type Error = Error;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::try_from(value.as_str())
    }
}

/// The schema as an SQL identifier, the way Postgres prints it: bare when the catalog name is a
/// lower-case identifier, double-quoted otherwise.
impl fmt::Display for SchemaName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if is_bare_lower_identifier(&self.resolved) {
            formatter.write_str(&self.resolved)
        } else {
            write!(formatter, "\"{}\"", self.resolved)
        }
    }
}

fn unquoted(value: &str) -> Option<&str> {
    value
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
}

fn is_bare_identifier(value: &str) -> bool {
    let mut characters = value.chars();
    characters
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && characters.all(|rest| rest.is_ascii_alphanumeric() || rest == '_')
}

fn is_bare_lower_identifier(value: &str) -> bool {
    is_bare_identifier(value)
        && !value
            .chars()
            .any(|character| character.is_ascii_uppercase())
}

fn is_safe_quoted(value: &str) -> bool {
    !value
        .chars()
        .any(|character| UNSAFE_IN_QUOTES.contains(&character) || character.is_control())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_from_a_str() {
        assert_eq!(
            "\"Jobs\"".parse::<SchemaName>().unwrap().resolved(),
            "Jobs"
        );
        assert!(matches!(
            "1jobs".parse::<SchemaName>(),
            Err(Error::InvalidSchemaName(_))
        ));
    }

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

    fn schema(raw: &str) -> SchemaName {
        SchemaName::try_from(raw).unwrap()
    }

    fn rejected(raw: &str) -> bool {
        matches!(
            SchemaName::try_from(raw),
            Err(Error::InvalidSchemaName(_))
        )
    }

    #[test]
    fn a_bare_name_keeps_its_text_and_resolves_folded_to_lower_case() {
        let name = schema("PgBoss_Test");
        assert_eq!(name.as_str(), "PgBoss_Test");
        assert_eq!(name.to_string(), "pgboss_test");
        assert_eq!(name.resolved(), "pgboss_test");
    }

    #[test]
    fn a_quoted_name_resolves_verbatim() {
        let name = schema("\"PgBoss Test\"");
        assert_eq!(name.as_str(), "\"PgBoss Test\"");
        assert_eq!(name.to_string(), "\"PgBoss Test\"");
        assert_eq!(name.resolved(), "PgBoss Test");
    }

    #[test]
    fn quotes_that_change_nothing_are_dropped() {
        assert_eq!(schema("\"pgboss\""), schema("pgboss"));
        assert_eq!(schema("\"pgboss\"").as_str(), "pgboss");
    }

    #[test]
    fn its_text_parses_back_to_the_same_name() {
        for raw in ["pgboss", "PgBoss", "\"PgBoss\"", "\"with space\""] {
            let name = schema(raw);
            assert_eq!(schema(name.as_str()), name);
        }
    }

    #[test]
    fn its_identifier_names_the_same_schema() {
        for raw in ["pgboss", "PgBoss", "\"PgBoss\"", "\"with space\""] {
            let name = schema(raw);
            assert_eq!(
                schema(&name.to_string()).resolved(),
                name.resolved()
            );
        }
    }

    #[test]
    fn rejects_bare_names_that_are_not_identifiers() {
        for raw in ["1abc", "my-schema", "with space", "bad'name", "\"", "\"\""] {
            assert!(
                rejected(raw),
                "expected {raw:?} to be rejected"
            );
        }
    }

    #[test]
    fn rejects_quoted_names_with_characters_that_break_the_sql_they_go_into() {
        for raw in [
            "\"a\"b\"", "\"a'b\"", "\"a%Ib\"", "\"a$b\"", "\"a.b\"", "\"a\\b\"", "\"a\nb\"",
        ] {
            assert!(
                rejected(raw),
                "expected {raw:?} to be rejected"
            );
        }
    }

    #[test]
    fn measures_the_limit_on_the_resolved_name() {
        let at_limit = format!("\"{}\"", "A".repeat(MAX_BYTES));
        let over_limit = format!("\"{}\"", "A".repeat(MAX_BYTES + 1));
        assert!(SchemaName::try_from(at_limit.as_str()).is_ok());
        assert!(rejected(&over_limit));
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

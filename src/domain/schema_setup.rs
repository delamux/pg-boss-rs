use super::defaults::SCHEMA_VERSION;

/// What [`PgBoss::start`](crate::PgBoss::start) did to the database schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SchemaSetup {
    /// There was no schema: it was installed at the current version.
    Installed,
    /// The schema was at an older version and was migrated to the current one.
    Migrated {
        /// The version it was at.
        from: i32,
    },
    /// The schema was already at the current version.
    Current,
    /// The schema is at a version newer than this client knows, left as it was; a
    /// `schema_newer` warning is raised.
    Newer {
        /// The version it is at.
        version: i32,
    },
}

impl SchemaSetup {
    pub(crate) fn from_previous(previous: Option<i32>) -> Self {
        match previous {
            None => Self::Installed,
            Some(from) if from < SCHEMA_VERSION => Self::Migrated { from },
            Some(version) if version > SCHEMA_VERSION => Self::Newer { version },
            Some(_) => Self::Current,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_previous_schema_means_it_was_installed() {
        assert_eq!(
            SchemaSetup::from_previous(None),
            SchemaSetup::Installed
        );
    }

    #[test]
    fn an_older_schema_was_migrated_from_its_version() {
        assert_eq!(
            SchemaSetup::from_previous(Some(25)),
            SchemaSetup::Migrated { from: 25 }
        );
    }

    #[test]
    fn a_schema_at_the_current_version_was_left_as_it_was() {
        assert_eq!(
            SchemaSetup::from_previous(Some(SCHEMA_VERSION)),
            SchemaSetup::Current
        );
    }

    #[test]
    fn a_newer_schema_was_left_as_it_was() {
        assert_eq!(
            SchemaSetup::from_previous(Some(SCHEMA_VERSION + 1)),
            SchemaSetup::Newer {
                version: SCHEMA_VERSION + 1
            }
        );
    }
}

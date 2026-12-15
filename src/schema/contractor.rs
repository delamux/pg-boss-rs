use crate::{
    Error,
    db::{Database, Statement},
    domain::{SchemaName, defaults::SCHEMA_VERSION},
    plans::install,
};

const CREATE_RACE_MESSAGE: &str = "already exists";

/// How a missing schema is installed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Setup {
    /// Whether the install creates the schema itself.
    pub(crate) create_schema: bool,
    /// Whether to install even though a schema differing only in case holds an install.
    pub(crate) allow_case_variant: bool,
}

pub(crate) async fn start(
    db: &Database,
    schema: &SchemaName,
    setup: Setup,
) -> Result<Option<i32>, Error> {
    match installed_version(db, schema).await? {
        Some(version) if version < SCHEMA_VERSION => {
            crate::schema::migrations::migrate(db, schema, version).await?;
            Ok(Some(version))
        }
        Some(version) => Ok(Some(version)),
        None => {
            if !setup.allow_case_variant {
                refuse_case_variants(db, schema).await?;
            }
            create_with(db, schema, setup.create_schema)
                .await
                .map(|()| None)
        }
    }
}

/// Fails when pg-boss is installed in a schema whose name differs from `schema` only in case:
/// installing beside it would leave its jobs out of sight. A probe that cannot run blocks nothing.
async fn refuse_case_variants(db: &Database, schema: &SchemaName) -> Result<(), Error> {
    let variants: Vec<String> = Statement::new(install::schema_case_variants())
        .bind(schema.resolved())
        .fetch_scalars(&mut db.pool())
        .await
        .unwrap_or_default();
    match variants.is_empty() {
        true => Ok(()),
        false => Err(Error::SchemaCaseVariant {
            schema: schema.to_string(),
            variants,
        }),
    }
}

pub(crate) async fn installed_version(
    db: &Database,
    schema: &SchemaName,
) -> Result<Option<i32>, Error> {
    let version_table: Option<String> = Statement::new(install::version_table_exists(schema))
        .fetch_scalar(&mut db.pool())
        .await?;
    match version_table {
        None => Ok(None),
        Some(_) => Ok(
            Statement::new(install::get_version(schema))
                .fetch_optional_scalar(&mut db.pool())
                .await?,
        ),
    }
}

pub(crate) async fn create(db: &Database, schema: &SchemaName) -> Result<(), Error> {
    create_with(db, schema, true).await
}

async fn create_with(db: &Database, schema: &SchemaName, create_schema: bool) -> Result<(), Error> {
    db.execute_script(install::install_with(
        schema,
        create_schema,
    ))
    .await
    .or_else(|error| {
        error
            .message_contains(CREATE_RACE_MESSAGE)
            .then_some(())
            .ok_or(error)
    })
}

/// For clients that do not migrate: fails unless the version this crate needs is installed.
pub(crate) async fn assert_installed(
    db: &Database,
    schema: &SchemaName,
) -> Result<Option<i32>, Error> {
    let installed = installed_version(db, schema).await?;
    installed
        .filter(|version| *version == SCHEMA_VERSION)
        .map(Some)
        .ok_or(Error::SchemaNotInstalled {
            installed,
            expected: SCHEMA_VERSION,
        })
}

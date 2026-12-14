//! Where the connection and schema come from: the command line, then the environment, then a
//! config file. Resolution is pure; only [`load_file`] touches the disk.

use std::path::{Path, PathBuf};

use serde::Deserialize;
use serde_json::Value;

use crate::args::Overrides;

/// The files read when no `--config` names one, in order.
const DEFAULT_FILES: [&str; 3] = ["pgboss.json", ".pgbossrc", ".pgbossrc.json"];
/// The only backend this port speaks.
const POSTGRES: &str = "postgres";
/// The in-process backend, which no command line can reach.
const PGLITE: &str = "pglite";

/// Environment variables read, by what they set.
pub mod env {
    pub const DATABASE_URL: &str = "PGBOSS_DATABASE_URL";
    pub const HOST: &str = "PGBOSS_HOST";
    pub const PORT: &str = "PGBOSS_PORT";
    pub const DATABASE: &str = "PGBOSS_DATABASE";
    pub const USER: &str = "PGBOSS_USER";
    pub const PASSWORD: &str = "PGBOSS_PASSWORD";
    pub const SCHEMA: &str = "PGBOSS_SCHEMA";
    pub const BACKEND: &str = "PGBOSS_BACKEND";
}

/// A config file's settings. Every one is optional.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileConfig {
    pub host: Option<String>,
    pub port: Option<u16>,
    pub database: Option<String>,
    pub user: Option<String>,
    pub password: Option<String>,
    pub connection_string: Option<String>,
    pub schema: Option<String>,
    /// `true`, or an options object, turns TLS on.
    pub ssl: Option<Value>,
    pub backend: Option<String>,
}

/// How to reach the database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Connection {
    Url(String),
    Parts {
        host: Option<String>,
        port: Option<u16>,
        database: Option<String>,
        user: Option<String>,
        password: Option<String>,
    },
}

/// Everything a command needs to know about its target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    pub schema: String,
    pub connection: Option<Connection>,
    pub ssl: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    #[error(
        "--config (-c) takes a config file path. Pass a connection string with --connection-string."
    )]
    ConfigIsUrl,
    #[error("Config file not found: {0}")]
    NotFound(String),
    #[error("Error reading config file {path}: {message}")]
    Unreadable { path: String, message: String },
    #[error("Invalid port: {0}")]
    InvalidPort(String),
    #[error("the pglite backend is in-process and cannot be used from the CLI.")]
    Pglite,
    #[error("the {0} backend is not supported: this port speaks PostgreSQL only.")]
    UnsupportedBackend(String),
}

fn looks_like_url(value: &str) -> bool {
    value
        .trim_start()
        .split_once("://")
        .is_some_and(|(scheme, _)| {
            scheme
                .chars()
                .next()
                .is_some_and(|first| first.is_ascii_alphabetic())
                && scheme
                    .chars()
                    .all(|character| character.is_ascii_alphanumeric() || "+.-".contains(character))
        })
}

/// Reads the config file `named` with `--config`, or the first default file present in `dir`.
/// A named file must exist; the defaults are optional. Returns the path read, if any.
pub fn load_file(
    named: Option<&str>,
    dir: &Path,
) -> Result<Option<(PathBuf, FileConfig)>, ConfigError> {
    let path = match named {
        Some(named) if looks_like_url(named) => return Err(ConfigError::ConfigIsUrl),
        Some(named) => {
            let path = dir.join(named);
            if named.is_empty() || !path.exists() {
                return Err(ConfigError::NotFound(named.to_string()));
            }
            Some(path)
        }
        None => DEFAULT_FILES
            .iter()
            .map(|file| dir.join(file))
            .find(|path| path.exists()),
    };
    path.map(|path| {
        let unreadable = |message: String| ConfigError::Unreadable {
            path: path.display().to_string(),
            message,
        };
        std::fs::read_to_string(&path)
            .map_err(|error| unreadable(error.to_string()))
            .and_then(|content| {
                serde_json::from_str(&content).map_err(|error| unreadable(error.to_string()))
            })
            .map(|config| (path.clone(), config))
    })
    .transpose()
}

fn ssl_on(value: &Value) -> bool {
    match value {
        Value::Bool(on) => *on,
        Value::Null => false,
        _ => true,
    }
}

/// The schema to use: the command line, the environment, the file, then the default.
pub fn schema(
    overrides: &Overrides,
    env: impl Fn(&str) -> Option<String>,
    file: &FileConfig,
    default: &str,
) -> String {
    overrides
        .schema
        .clone()
        .or_else(|| env(env::SCHEMA))
        .or_else(|| file.schema.clone())
        .unwrap_or_else(|| default.to_string())
}

/// Resolves the settings. A connection is `None` when nothing names a connection string, a
/// host or a database.
pub fn resolve(
    overrides: &Overrides,
    env: impl Fn(&str) -> Option<String>,
    file: &FileConfig,
    default_schema: &str,
) -> Result<Settings, ConfigError> {
    let backend = overrides
        .backend
        .clone()
        .or_else(|| env(env::BACKEND))
        .or_else(|| file.backend.clone());
    match backend.as_deref() {
        None | Some(POSTGRES) => {}
        Some(PGLITE) => return Err(ConfigError::Pglite),
        Some(other) => {
            return Err(ConfigError::UnsupportedBackend(
                other.to_string(),
            ));
        }
    }

    let pick = |flag: &Option<String>, variable: &str, from_file: &Option<String>| {
        flag.clone()
            .or_else(|| env(variable))
            .or_else(|| from_file.clone())
    };
    let port = match overrides.port.clone().or_else(|| env(env::PORT)) {
        Some(port) => Some(
            port.trim()
                .parse::<u16>()
                .map_err(|_| ConfigError::InvalidPort(port))?,
        ),
        None => file.port,
    };
    let url = pick(
        &overrides.connection_string,
        env::DATABASE_URL,
        &file.connection_string,
    );
    let host = pick(&overrides.host, env::HOST, &file.host);
    let database = pick(
        &overrides.database,
        env::DATABASE,
        &file.database,
    );
    let connection = match (
        url,
        host.is_some() || database.is_some(),
    ) {
        (Some(url), _) => Some(Connection::Url(url)),
        (None, true) => Some(Connection::Parts {
            host,
            port,
            database,
            user: pick(&overrides.user, env::USER, &file.user),
            password: pick(
                &overrides.password,
                env::PASSWORD,
                &file.password,
            ),
        }),
        (None, false) => None,
    };
    Ok(Settings {
        schema: schema(overrides, &env, file, default_schema),
        connection,
        ssl: overrides.ssl || file.ssl.as_ref().is_some_and(ssl_on),
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn environment(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |name| map.get(name).cloned()
    }

    #[test]
    fn the_command_line_wins_over_the_environment_and_the_file() {
        let overrides = Overrides {
            schema: Some("cli".into()),
            host: Some("cli-host".into()),
            ..Overrides::default()
        };
        let env = environment(&[
            (env::SCHEMA, "env"),
            (env::HOST, "env-host"),
            (env::USER, "env-user"),
        ]);
        let file = FileConfig {
            schema: Some("file".into()),
            user: Some("file-user".into()),
            port: Some(6000),
            ..FileConfig::default()
        };
        let settings = resolve(&overrides, env, &file, "pgboss").unwrap();
        assert_eq!(settings.schema, "cli");
        assert_eq!(
            settings.connection,
            Some(Connection::Parts {
                host: Some("cli-host".into()),
                port: Some(6000),
                database: None,
                user: Some("env-user".into()),
                password: None,
            })
        );
    }

    #[test]
    fn a_connection_string_wins_over_the_parts() {
        let env = environment(&[(env::DATABASE_URL, "postgres://u@h/d"), (env::HOST, "h2")]);
        let settings = resolve(
            &Overrides::default(),
            env,
            &FileConfig::default(),
            "pgboss",
        )
        .unwrap();
        assert_eq!(
            settings.connection,
            Some(Connection::Url(
                "postgres://u@h/d".into()
            ))
        );
        assert_eq!(settings.schema, "pgboss");
    }

    #[test]
    fn without_a_url_host_or_database_there_is_no_connection() {
        let overrides = Overrides {
            user: Some("me".into()),
            ..Overrides::default()
        };
        let settings = resolve(
            &overrides,
            environment(&[]),
            &FileConfig::default(),
            "pgboss",
        )
        .unwrap();
        assert_eq!(settings.connection, None);
    }

    #[test]
    fn backends_other_than_postgres_and_bad_ports_are_rejected() {
        let with = |backend: &str| Overrides {
            backend: Some(backend.into()),
            ..Overrides::default()
        };
        let resolve_with = |overrides: &Overrides| {
            resolve(
                overrides,
                environment(&[]),
                &FileConfig::default(),
                "pgboss",
            )
        };
        assert!(resolve_with(&with("postgres")).is_ok());
        assert_eq!(
            resolve_with(&with("pglite")),
            Err(ConfigError::Pglite)
        );
        assert_eq!(
            resolve_with(&with("cockroachdb")),
            Err(ConfigError::UnsupportedBackend(
                "cockroachdb".into()
            ))
        );
        let port = Overrides {
            port: Some("lots".into()),
            ..Overrides::default()
        };
        assert_eq!(
            resolve_with(&port),
            Err(ConfigError::InvalidPort("lots".into()))
        );
    }

    #[test]
    fn ssl_comes_from_the_flag_or_a_truthy_file_setting() {
        let file = |ssl: Value| FileConfig {
            ssl: Some(ssl),
            ..FileConfig::default()
        };
        let on = |file: FileConfig| {
            resolve(
                &Overrides::default(),
                environment(&[]),
                &file,
                "pgboss",
            )
            .unwrap()
            .ssl
        };
        assert!(on(file(Value::Bool(true))));
        assert!(on(file(
            serde_json::json!({"rejectUnauthorized": false})
        )));
        assert!(!on(file(Value::Bool(false))));
    }

    #[test]
    fn a_config_url_is_refused_and_a_missing_named_file_is_an_error() {
        let dir = std::env::temp_dir();
        assert_eq!(
            load_file(Some("postgres://secret@x/y"), &dir),
            Err(ConfigError::ConfigIsUrl)
        );
        assert_eq!(
            load_file(Some("no-such-pgboss-config.json"), &dir),
            Err(ConfigError::NotFound(
                "no-such-pgboss-config.json".into()
            ))
        );
    }

    #[test]
    fn a_config_file_is_read_in_camel_case() {
        let config: FileConfig = serde_json::from_str(
            r#"{"connectionString":"postgres://a/b","port":5433,"ssl":false}"#,
        )
        .unwrap();
        assert_eq!(
            config.connection_string.as_deref(),
            Some("postgres://a/b")
        );
        assert_eq!(config.port, Some(5433));
    }
}

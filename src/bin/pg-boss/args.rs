//! The command line, read into what to do. Pure: no environment, files or connections.

/// A schema-changing command's SQL can be printed instead of run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DryRun(pub bool);

/// What `plans` prints.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Plan {
    Create,
    Migrate,
    Rollback,
    Uninstall,
}

impl Plan {
    pub const AVAILABLE: &str = "create, migrate, rollback, uninstall";

    fn parse(name: Option<&str>) -> Result<Self, ArgsError> {
        match name {
            None | Some("migrate") => Ok(Self::Migrate),
            Some("create" | "construct") => Ok(Self::Create),
            Some("rollback") => Ok(Self::Rollback),
            Some("uninstall") => Ok(Self::Uninstall),
            Some(other) => Err(ArgsError::UnknownPlan(
                other.to_string(),
            )),
        }
    }
}

/// What to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Command {
    Help,
    Version,
    Doctor { fix: bool },
    Create(DryRun),
    Migrate(DryRun),
    Rollback(DryRun),
    Plans(Plan),
    Reindex { dry_run: DryRun, force: bool },
}

/// Connection and schema settings given on the command line; each one wins over the
/// environment and the config file.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Overrides {
    pub config: Option<String>,
    pub schema: Option<String>,
    pub host: Option<String>,
    pub port: Option<String>,
    pub database: Option<String>,
    pub user: Option<String>,
    pub password: Option<String>,
    pub connection_string: Option<String>,
    pub ssl: bool,
    pub backend: Option<String>,
}

/// A parsed command line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Invocation {
    pub command: Command,
    pub overrides: Overrides,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ArgsError {
    #[error("Unknown option '{0}'")]
    UnknownOption(String),
    #[error("Option '{0}' needs a value")]
    MissingValue(String),
    #[error("Option '{0}' does not take a value")]
    UnexpectedValue(String),
    #[error("Unknown command: {0}")]
    UnknownCommand(String),
    #[error("Unknown plans subcommand: {0}")]
    UnknownPlan(String),
}

/// The options that take a value, by every name they answer to.
#[derive(Debug, Clone, Copy)]
enum Valued {
    Config,
    Schema,
    Host,
    Port,
    Database,
    User,
    Password,
    ConnectionString,
    Backend,
}

#[derive(Debug, Clone, Copy)]
enum Flag {
    Help,
    Ssl,
    DryRun,
    Force,
    Fix,
}

enum Opt {
    Valued(Valued),
    Flag(Flag),
}

fn option(name: &str) -> Option<Opt> {
    let valued = |option| Some(Opt::Valued(option));
    let flag = |option| Some(Opt::Flag(option));
    match name {
        "--config" | "-c" => valued(Valued::Config),
        "--schema" | "-s" => valued(Valued::Schema),
        "--host" => valued(Valued::Host),
        "--port" => valued(Valued::Port),
        "--database" | "-d" => valued(Valued::Database),
        "--user" | "-u" => valued(Valued::User),
        "--password" | "-p" => valued(Valued::Password),
        "--connection-string" => valued(Valued::ConnectionString),
        "--backend" => valued(Valued::Backend),
        "--help" | "-h" => flag(Flag::Help),
        "--ssl" => flag(Flag::Ssl),
        "--dry-run" => flag(Flag::DryRun),
        "--force" => flag(Flag::Force),
        "--fix" => flag(Flag::Fix),
        _ => None,
    }
}

#[derive(Default)]
struct Flags {
    help: bool,
    dry_run: bool,
    force: bool,
    fix: bool,
}

/// Reads the arguments after the program name.
pub fn parse<I, S>(arguments: I) -> Result<Invocation, ArgsError>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let mut overrides = Overrides::default();
    let mut flags = Flags::default();
    let mut positionals = Vec::new();
    let mut arguments = arguments.into_iter().map(Into::into);

    while let Some(argument) = arguments.next() {
        if !argument.starts_with('-') || argument == "-" {
            positionals.push(argument);
            continue;
        }
        let (name, inline) = match argument.split_once('=') {
            Some((name, value)) if name.starts_with("--") => (
                name.to_string(),
                Some(value.to_string()),
            ),
            _ => (argument.clone(), None),
        };
        match option(&name).ok_or_else(|| ArgsError::UnknownOption(name.clone()))? {
            Opt::Flag(flag) => {
                if inline.is_some() {
                    return Err(ArgsError::UnexpectedValue(name));
                }
                match flag {
                    Flag::Help => flags.help = true,
                    Flag::Ssl => overrides.ssl = true,
                    Flag::DryRun => flags.dry_run = true,
                    Flag::Force => flags.force = true,
                    Flag::Fix => flags.fix = true,
                }
            }
            Opt::Valued(option) => {
                let value = inline
                    .or_else(|| arguments.next())
                    .ok_or_else(|| ArgsError::MissingValue(name.clone()))?;
                let slot = match option {
                    Valued::Config => &mut overrides.config,
                    Valued::Schema => &mut overrides.schema,
                    Valued::Host => &mut overrides.host,
                    Valued::Port => &mut overrides.port,
                    Valued::Database => &mut overrides.database,
                    Valued::User => &mut overrides.user,
                    Valued::Password => &mut overrides.password,
                    Valued::ConnectionString => &mut overrides.connection_string,
                    Valued::Backend => &mut overrides.backend,
                };
                *slot = Some(value);
            }
        }
    }

    let dry_run = DryRun(flags.dry_run);
    let command = match (
        flags.help,
        positionals.first().map(String::as_str),
    ) {
        (true, _) | (false, None) => Command::Help,
        (false, Some("version")) => Command::Version,
        (false, Some("doctor")) => Command::Doctor { fix: flags.fix },
        (false, Some("create")) => Command::Create(dry_run),
        (false, Some("migrate")) => Command::Migrate(dry_run),
        (false, Some("rollback")) => Command::Rollback(dry_run),
        (false, Some("plans")) => Command::Plans(Plan::parse(
            positionals.get(1).map(String::as_str),
        )?),
        (false, Some("reindex")) => Command::Reindex {
            dry_run,
            force: flags.force,
        },
        (false, Some(other)) => {
            return Err(ArgsError::UnknownCommand(
                other.to_string(),
            ));
        }
    };
    Ok(Invocation { command, overrides })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn command(arguments: &[&str]) -> Result<Command, ArgsError> {
        parse(arguments.iter().copied()).map(|invocation| invocation.command)
    }

    #[test]
    fn no_command_or_help_prints_help() {
        assert_eq!(command(&[]), Ok(Command::Help));
        assert_eq!(
            command(&["migrate", "--help"]),
            Ok(Command::Help)
        );
        assert_eq!(command(&["-h"]), Ok(Command::Help));
    }

    #[test]
    fn commands_carry_their_flags() {
        assert_eq!(
            command(&["migrate", "--dry-run"]),
            Ok(Command::Migrate(DryRun(true)))
        );
        assert_eq!(
            command(&["create"]),
            Ok(Command::Create(DryRun(false)))
        );
        assert_eq!(
            command(&["doctor", "--fix"]),
            Ok(Command::Doctor { fix: true })
        );
        assert_eq!(
            command(&["reindex", "--force", "--dry-run"]),
            Ok(Command::Reindex {
                dry_run: DryRun(true),
                force: true
            })
        );
    }

    #[test]
    fn plans_default_to_migrate_and_know_construct() {
        assert_eq!(
            command(&["plans"]),
            Ok(Command::Plans(Plan::Migrate))
        );
        assert_eq!(
            command(&["plans", "construct"]),
            Ok(Command::Plans(Plan::Create))
        );
        assert_eq!(
            command(&["plans", "uninstall"]),
            Ok(Command::Plans(Plan::Uninstall))
        );
        assert_eq!(
            command(&["plans", "nope"]),
            Err(ArgsError::UnknownPlan("nope".into()))
        );
    }

    #[test]
    fn options_take_values_separately_inline_or_by_short_name() {
        let invocation = parse([
            "version",
            "-s",
            "jobs",
            "--host=db",
            "--port",
            "5433",
            "-u",
            "me",
            "--connection-string",
            "postgres://x/y",
            "--ssl",
        ])
        .unwrap();
        assert_eq!(
            invocation.overrides.schema.as_deref(),
            Some("jobs")
        );
        assert_eq!(
            invocation.overrides.host.as_deref(),
            Some("db")
        );
        assert_eq!(
            invocation.overrides.port.as_deref(),
            Some("5433")
        );
        assert_eq!(
            invocation.overrides.user.as_deref(),
            Some("me")
        );
        assert_eq!(
            invocation.overrides.connection_string.as_deref(),
            Some("postgres://x/y")
        );
        assert!(invocation.overrides.ssl);
    }

    #[test]
    fn mistakes_are_errors() {
        assert_eq!(
            command(&["dance"]),
            Err(ArgsError::UnknownCommand(
                "dance".into()
            ))
        );
        assert_eq!(
            command(&["migrate", "--bogus"]),
            Err(ArgsError::UnknownOption(
                "--bogus".into()
            ))
        );
        assert_eq!(
            command(&["migrate", "--schema"]),
            Err(ArgsError::MissingValue(
                "--schema".into()
            ))
        );
        assert_eq!(
            command(&["migrate", "--ssl=yes"]),
            Err(ArgsError::UnexpectedValue(
                "--ssl".into()
            ))
        );
    }
}

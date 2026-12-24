//! Keeps volatile third-party libraries behind `src/adapters/`: the rest of the crate speaks only
//! its own types (ids, timestamps, timezones, recurrences, telemetry hooks, SQL statements and
//! rows, tasks and timers), so swapping one of these libraries means writing a new adapter, not
//! touching the domain or the public API.
//!
//! It also keeps the rules between the crate's own modules: the domain is pure and names
//! libraries only through `domain/engines.rs`, plans build SQL from the domain alone, and only
//! `db/` opens and ends transactions.

use std::{
    fs,
    path::{Path, PathBuf},
};

/// Paths that may only appear under `src/adapters/`, each as a crate path (`name::`) or a `use`.
const CONFINED: [&str; 10] = [
    "chrono",
    "croner",
    "jiff",
    "rrule",
    "opentelemetry",
    "metrics",
    "sqlx",
    "tokio",
    "tokio_util",
    "uuid",
];

/// Files outside `src/adapters/` allowed to name one confined library.
///
/// Ids are UUIDs by contract: pg-boss stores them as `uuid`, and the public id types convert
/// to and from `uuid::Uuid`, so the value objects that wrap them name it.
const CONFINED_EXCEPTIONS: [(&str, &str); 1] = [("uuid", "src/domain/ids.rs")];

/// The domain's one seam to adapters and the runtime port.
const DOMAIN_SEAM: &str = "src/domain/engines.rs";

/// What domain code may name through `crate::`.
const DOMAIN_MAY_NAME: [&str; 3] = ["Error", "Payload", "domain"];

/// What the seam may name besides the domain's own paths.
const SEAM_MAY_NAME: [&str; 2] = ["adapters", "rt"];

/// What plans may name through `crate::`: SQL is built from domain values only.
const PLANS_MAY_NAME: [&str; 2] = ["domain", "plans"];

/// Driver calls that open, borrow or end a transaction or a connection.
const TRANSACTION_CONTROL: [&str; 4] = [
    "sql::acquire(",
    "sql::begin(",
    "sql::commit(",
    "sql::rolled_back(",
];

/// Files outside `src/db/` and `src/adapters/` allowed to control a transaction themselves.
///
/// A transactional handler is handed its transaction and hands it back to be committed, which a
/// scoped closure like `Database::in_transaction` cannot express.
const TRANSACTION_EXCEPTIONS: [&str; 1] = ["src/manager/transactional.rs"];

const ADAPTERS: &str = "src/adapters";

/// Source trees outside the library the check skips.
///
/// `src/bin/` is the `pg-boss` command line: a consumer of the library, like any application,
/// not part of it. It opens its own pool from discrete connection settings (host, port, user,
/// password, database, SSL mode) and hands it to `SchemaAdmin::new`; the library only builds pools
/// from a connection string, and giving it another way would add public API that a patch release
/// must not. The pool type it names is the one the library's public API takes. Its `main` also
/// keeps `#[tokio::main]`: an application picks its runtime, and the library's runtime port is
/// crate-private.
const EXEMPT: [&str; 1] = ["src/bin"];

fn rust_files(dir: &Path) -> Vec<PathBuf> {
    fs::read_dir(dir)
        .unwrap_or_else(|error| panic!("cannot read {}: {error}", dir.display()))
        .map(|entry| entry.expect("directory entry").path())
        .flat_map(|path| {
            if path.is_dir() {
                rust_files(&path)
            } else {
                path.extension()
                    .filter(|extension| *extension == "rs")
                    .map(|_| vec![path.clone()])
                    .unwrap_or_default()
            }
        })
        .collect()
}

/// The code of a line: without a trailing `//` comment, and empty for a comment line.
fn code_of(line: &str) -> &str {
    let trimmed = line.trim_start();
    if trimmed.starts_with("//") || trimmed.starts_with('*') || trimmed.starts_with("/*") {
        ""
    } else {
        line.split_once("//").map_or(line, |(code, _)| code)
    }
}

/// A file's code: comments removed, lines kept.
fn code_of_file(text: &str) -> String {
    text.lines().map(code_of).collect::<Vec<_>>().join("\n")
}

/// The first segment of every path the code starts at `crate::`, groups (`crate::{a, b::c}`)
/// expanded.
fn crate_paths(code: &str) -> Vec<String> {
    code.match_indices("crate::")
        .filter(|(at, _)| {
            code[..*at]
                .chars()
                .next_back()
                .is_none_or(|c| !is_ident_char(c))
        })
        .flat_map(|(at, prefix)| {
            let rest = &code[at + prefix.len()..];
            match rest.strip_prefix('{') {
                Some(group) => group_heads(group),
                None => vec![rest.chars().take_while(|c| is_ident_char(*c)).collect()],
            }
        })
        .collect()
}

/// The first segment of each top-level item of a `{...}` group, up to its closing brace.
fn group_heads(group: &str) -> Vec<String> {
    let mut depth = 0usize;
    let mut heads: Vec<String> = Vec::new();
    let mut reading = false;
    let mut item_start = true;
    for c in group.chars() {
        if let (true, true, Some(head)) = (
            reading,
            is_ident_char(c),
            heads.last_mut(),
        ) {
            head.push(c);
            continue;
        }
        reading = false;
        match c {
            '{' => depth += 1,
            '}' if depth == 0 => break,
            '}' => depth -= 1,
            ',' if depth == 0 => item_start = true,
            c if depth == 0 && item_start && is_ident_char(c) => {
                heads.push(c.to_string());
                reading = true;
                item_start = false;
            }
            _ => {}
        }
    }
    heads
}

fn relative(root: &Path, path: &Path) -> String {
    path.strip_prefix(root)
        .unwrap_or(path)
        .display()
        .to_string()
}

/// Every crate path a file under `dir` names that `allowed` does not list, as `file: path`.
fn foreign_paths(dir: &str, allowed: impl Fn(&str, &str) -> bool) -> Vec<String> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    rust_files(&root.join(dir))
        .into_iter()
        .flat_map(|path| {
            let file = relative(root, &path);
            let text = fs::read_to_string(&path).expect("source file must be readable");
            crate_paths(&code_of_file(&text))
                .into_iter()
                .filter(|head| !allowed(&file, head))
                .map(|head| format!("{file}: crate::{head}"))
                .collect::<Vec<_>>()
        })
        .collect()
}

fn is_ident_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

/// Whether `code` names the crate `name` as a path (`name::`, `name_sdk::` excluded) or a use
/// (`use name;`, `use name::{...}`), not as part of a longer identifier such as `host_metrics`.
fn mentions(code: &str, name: &str) -> bool {
    code.match_indices(name).any(|(at, _)| {
        let before = code[..at].chars().next_back();
        let after = &code[at + name.len()..];
        let starts_word = before.is_none_or(|c| !is_ident_char(c));
        let as_path = after.starts_with("::");
        let as_use = code.trim_start().starts_with("use ")
            && after.chars().next().is_none_or(|c| !is_ident_char(c));
        starts_word && (as_path || as_use)
    })
}

#[test]
fn volatile_libraries_stay_in_the_adapters() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let excepted = |relative: &str, name: &str| {
        CONFINED_EXCEPTIONS
            .iter()
            .any(|(library, file)| *library == name && *file == relative)
    };
    let skipped: Vec<PathBuf> = std::iter::once(ADAPTERS)
        .chain(EXEMPT)
        .map(|dir| root.join(dir))
        .collect();
    let offences: Vec<String> = rust_files(&root.join("src"))
        .into_iter()
        .filter(|path| !skipped.iter().any(|dir| path.starts_with(dir)))
        .flat_map(|path| {
            let text = fs::read_to_string(&path).expect("source file must be readable");
            let relative = path
                .strip_prefix(root)
                .unwrap_or(&path)
                .display()
                .to_string();
            text.lines()
                .enumerate()
                .flat_map(|(number, line)| {
                    CONFINED
                        .iter()
                        .filter(|name| mentions(code_of(line), name))
                        .filter(|name| !excepted(&relative, name))
                        .map(|name| {
                            format!(
                                "{relative}:{}: {name}: {}",
                                number + 1,
                                line.trim()
                            )
                        })
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(
        offences.is_empty(),
        "these libraries belong under {ADAPTERS}/:\n{}",
        offences.join("\n")
    );
}

#[test]
fn the_domain_names_the_crate_only_through_its_seam() {
    let offences = foreign_paths("src/domain", |file, head| {
        DOMAIN_MAY_NAME.contains(&head) || (file == DOMAIN_SEAM && SEAM_MAY_NAME.contains(&head))
    });
    assert!(
        offences.is_empty(),
        "the domain names only {DOMAIN_MAY_NAME:?}, and {DOMAIN_SEAM} also {SEAM_MAY_NAME:?}:\n{}",
        offences.join("\n")
    );
}

#[test]
fn plans_build_sql_from_the_domain_alone() {
    let offences = foreign_paths("src/plans", |_, head| {
        PLANS_MAY_NAME.contains(&head)
    });
    assert!(
        offences.is_empty(),
        "plans name only {PLANS_MAY_NAME:?}:\n{}",
        offences.join("\n")
    );
}

#[test]
fn only_db_controls_transactions() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let offences: Vec<String> = rust_files(&root.join("src"))
        .into_iter()
        .map(|path| (relative(root, &path), path))
        .filter(|(file, _)| {
            !file.starts_with("src/db/")
                && !file.starts_with(ADAPTERS)
                && !TRANSACTION_EXCEPTIONS.contains(&file.as_str())
        })
        .flat_map(|(file, path)| {
            let text = fs::read_to_string(&path).expect("source file must be readable");
            let code = code_of_file(&text);
            TRANSACTION_CONTROL
                .iter()
                .filter(|call| code.contains(*call))
                .map(|call| format!("{file}: {call}"))
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(
        offences.is_empty(),
        "transactions are opened and ended in src/db/ (Database::in_transaction, rolled_back, \
         locked):\n{}",
        offences.join("\n")
    );
}

#[test]
fn crate_paths_expand_groups_to_their_heads() {
    assert_eq!(
        crate_paths("use crate::Error;"),
        ["Error"]
    );
    assert_eq!(
        crate_paths("use crate::{\n    Error,\n    adapters::{sql, time},\n    domain::Job,\n};"),
        ["Error", "adapters", "domain"]
    );
    assert_eq!(
        crate_paths("let x = crate::rt::spawn(f);"),
        ["rt"]
    );
    assert!(crate_paths("use pg_boss_crate::x;").is_empty());
}

#[test]
fn the_check_tells_crate_paths_from_longer_names() {
    assert!(mentions(
        "use chrono::{DateTime, Utc};",
        "chrono"
    ));
    assert!(mentions(
        "let at = chrono::Utc::now();",
        "chrono"
    ));
    assert!(mentions(
        "use chrono_tz::Tz;",
        "chrono_tz"
    ));
    assert!(mentions("use rrule;", "rrule"));
    assert!(mentions(
        "opentelemetry::global::meter(\"x\")",
        "opentelemetry"
    ));
    assert!(!mentions(
        "use crate::adapters::time_chrono;",
        "chrono"
    ));
    assert!(!mentions(
        "cron_croner::CronerSchedule::parse(text)",
        "croner"
    ));
    assert!(!mentions(
        "#[cfg(feature = \"opentelemetry\")]",
        "opentelemetry"
    ));
    assert!(!mentions(
        "crate::host_metrics::Sampler",
        "metrics"
    ));
    assert!(mentions(
        "use sqlx::{PgPool, postgres::PgPoolOptions};",
        "sqlx"
    ));
    assert!(mentions(
        "let rows = sqlx::query(sql).fetch_all(pool).await?;",
        "sqlx"
    ));
    assert!(mentions(
        "#[derive(Debug, sqlx::FromRow)]",
        "sqlx"
    ));
    assert!(!mentions(
        "use crate::adapters::sql_sqlx::types;",
        "sqlx"
    ));
    assert!(!mentions(
        "const DRIVER: &str = \"sqlx\";",
        "sqlx"
    ));
    assert!(mentions(
        "tokio::spawn(async move {})",
        "tokio"
    ));
    assert!(mentions("#[tokio::test]", "tokio"));
    assert!(mentions(
        "use tokio_util::sync::CancellationToken;",
        "tokio_util"
    ));
    assert!(!mentions(
        "use tokio_util::sync::CancellationToken;",
        "tokio"
    ));
    assert!(!mentions(
        "use crate::adapters::rt_tokio;",
        "tokio"
    ));
    assert_eq!(code_of("/// see chrono::DateTime"), "");
    assert_eq!(
        code_of("let x = 1; // chrono::Utc"),
        "let x = 1; "
    );
}

/// The `pub enum` declarations of a file whose attributes leave out `#[non_exhaustive]`, by name.
fn exhaustive_public_enums(code: &str) -> Vec<String> {
    let lines: Vec<&str> = code.lines().collect();
    lines
        .iter()
        .enumerate()
        .filter_map(|(index, line)| {
            let name = line.trim_start().strip_prefix("pub enum ")?;
            let attributes = lines[..index]
                .iter()
                .rev()
                .map(|line| line.trim())
                .take_while(|line| line.starts_with("#[") || line.is_empty());
            let marked = attributes
                .into_iter()
                .any(|line| line == "#[non_exhaustive]");
            let name: String = name.chars().take_while(|&c| is_ident_char(c)).collect();
            (!marked).then_some(name)
        })
        .collect()
}

#[test]
fn public_enums_are_non_exhaustive() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let offences: Vec<String> = rust_files(&root.join("src"))
        .into_iter()
        .map(|path| (relative(root, &path), path))
        .filter(|(file, _)| !EXEMPT.iter().any(|exempt| file.starts_with(exempt)))
        .flat_map(|(file, path)| {
            let text = fs::read_to_string(&path).expect("source file must be readable");
            exhaustive_public_enums(&code_of_file(&text))
                .into_iter()
                .map(move |name| format!("{file}: {name}"))
        })
        .collect();
    assert!(
        offences.is_empty(),
        "public enums are #[non_exhaustive], so a release can add a variant without breaking \
         callers:\n{}",
        offences.join("\n")
    );
}

#[test]
fn an_enum_is_marked_by_its_own_attributes() {
    let code = "#[non_exhaustive]\npub enum Marked {}\n\n#[derive(Debug)]\npub enum Bare {}";
    assert_eq!(
        exhaustive_public_enums(code),
        vec!["Bare".to_string()]
    );
}

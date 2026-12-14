//! Keeps volatile third-party libraries behind `src/adapters/`: the rest of the crate speaks only
//! its own types (ids, timestamps, timezones, recurrences, telemetry hooks), so swapping one of
//! these libraries means writing a new adapter, not touching the domain or the public API.

use std::{
    fs,
    path::{Path, PathBuf},
};

/// Paths that may only appear under `src/adapters/`, each as a crate path (`name::`) or a `use`.
const CONFINED: [&str; 5] = ["chrono", "chrono_tz", "croner", "rrule", "opentelemetry"];

const ADAPTERS: &str = "src/adapters";

fn rust_files(dir: &Path) -> Vec<PathBuf> {
    fs::read_dir(dir)
        .unwrap_or_else(|error| panic!("cannot read {}: {error}", dir.display()))
        .map(|entry| entry.expect("directory entry").path())
        .flat_map(|path| match path.is_dir() {
            true => rust_files(&path),
            false => path
                .extension()
                .filter(|extension| *extension == "rs")
                .map(|_| vec![path.clone()])
                .unwrap_or_default(),
        })
        .collect()
}

/// The code of a line: without a trailing `//` comment, and empty for a comment line.
fn code_of(line: &str) -> &str {
    let trimmed = line.trim_start();
    match trimmed.starts_with("//") || trimmed.starts_with('*') || trimmed.starts_with("/*") {
        true => "",
        false => line.split_once("//").map_or(line, |(code, _)| code),
    }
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
    let adapters = root.join(ADAPTERS);
    let offences: Vec<String> = rust_files(&root.join("src"))
        .into_iter()
        .filter(|path| !path.starts_with(&adapters))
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
    assert_eq!(code_of("/// see chrono::DateTime"), "");
    assert_eq!(
        code_of("let x = 1; // chrono::Utc"),
        "let x = 1; "
    );
}

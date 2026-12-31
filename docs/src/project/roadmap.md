# Roadmap and changelog

- The plan, phase by phase: [ROADMAP.md](https://github.com/delamux/pg-boss-rs/blob/main/ROADMAP.md).
- What changed in each release: [CHANGELOG.md](https://github.com/delamux/pg-boss-rs/blob/main/CHANGELOG.md).

## Versioning

The project follows Semantic Versioning. Before 1.0, a minor version may break the API and a
patch version never does. Every release states the pg-boss version and schema version it is
compatible with.

The minimum supported Rust version (MSRV) is 1.94, checked in CI. It follows sqlx's MSRV and
rises only in a minor release, never in a patch, with a CHANGELOG entry saying so.

1.0 waits for sqlx 1.0: sqlx types are part of the public API (the pool, `JobTransaction`,
`boss.on(&mut tx)`), so until sqlx is stable a sqlx upgrade can break ours. A CI job runs
cargo-semver-checks against the latest release, so a break never ships in a patch.

## Contributing

Issues and pull requests are welcome on
[GitHub](https://github.com/delamux/pg-boss-rs). The test suite needs a PostgreSQL database
and Node: `docker compose up -d` and `npm ci --prefix tests/node`, then `cargo test --all-features`.

## Acknowledgements

pg-boss-rs exists thanks to [pg-boss](https://github.com/timgit/pg-boss) by Tim Jones and its
contributors, whose design, schema and behaviour it follows.

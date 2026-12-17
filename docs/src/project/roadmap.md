# Roadmap and changelog

- The plan, phase by phase: [ROADMAP.md](https://github.com/delamux/pg-boss-rs/blob/main/ROADMAP.md).
- What changed in each release: [CHANGELOG.md](https://github.com/delamux/pg-boss-rs/blob/main/CHANGELOG.md).

## Versioning

The project follows Semantic Versioning. Before 1.0, a minor version may break the API and a
patch version never does. Every release states the pg-boss version and schema version it is
compatible with. The minimum supported Rust version is 1.94.

## Contributing

Issues and pull requests are welcome on
[GitHub](https://github.com/delamux/pg-boss-rs). The test suite needs a PostgreSQL database
and Node: `docker compose up -d` and `npm ci --prefix tests/node`, then `cargo test --all-features`.

## Acknowledgements

pg-boss-rs exists thanks to [pg-boss](https://github.com/timgit/pg-boss) by Tim Jones and its
contributors, whose design, schema and behaviour it follows.

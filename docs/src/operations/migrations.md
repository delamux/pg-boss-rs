# Migrations and the CLI

## Automatic migrations

`start()` installs the schema when it is missing and migrates it when it is older, up to version
49 (pg-boss 12.42). Migrations run under an advisory lock, so many clients can start at once.
Turn this off with `migrate(false)` and run migrations from a deploy step instead.

Every migration from schema 25 (pg-boss 9) up to 49 is supported, and every rollback back down.

## Deferred index builds (BAM)

Some migrations need new indexes on the job table. Building them inside the migration would lock
busy tables, so — like pg-boss — they are recorded as *BAM* commands and built afterwards with
`CREATE INDEX CONCURRENTLY` by a background task (`bam(true)`, every `bam_interval`, at least
10 s). Follow them with `Event::Bam`, `get_bam_status()` and `get_bam_entries(..)`.

## The CLI

The crate ships a `pg-boss` binary:

```bash
cargo install --git https://github.com/delamux/pg-boss-rs pg-boss
```

| Command | Does |
|---|---|
| `pg-boss create` | Creates the schema. |
| `pg-boss migrate` | Runs pending migrations, creating the schema if needed. |
| `pg-boss rollback` | Rolls back the last migration. |
| `pg-boss version` | Shows the schema version. |
| `pg-boss doctor` | Checks the schema and indexes for drift; `--fix` restores a `job_now()` left overridden by a killed test-clock run. |
| `pg-boss plans <command>` | Prints the SQL without running it (`--dry-run` also works on `migrate` and `reindex`). |
| `pg-boss reindex` | Rebuilds bloated job indexes concurrently; `--force` rebuilds all. |

Connection settings come from flags (`--connection-string`, `--host`, `--port`, `--database`,
`--user`, `--password`, `--ssl`, `--schema`), from environment variables (`PGBOSS_DATABASE_URL`,
`PGBOSS_HOST`, `PGBOSS_PORT`, `PGBOSS_DATABASE`, `PGBOSS_USER`, `PGBOSS_PASSWORD`,
`PGBOSS_SCHEMA`) or from a `pgboss.json` file (`--config`).

```bash
PGBOSS_DATABASE_URL=postgres://localhost/mydb pg-boss migrate
pg-boss plans migrate --dry-run > migrate.sql
```

## The `admin` module

For tooling of your own, `pg_boss::admin` exposes the SQL plans (create, migrate, rollback,
uninstall) and a `SchemaAdmin` that runs them.

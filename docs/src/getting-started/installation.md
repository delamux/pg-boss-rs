# Installation

## Requirements

- Rust 1.94 or newer (the MSRV, set by sqlx).
- PostgreSQL 13 or newer. CI runs on PostgreSQL 18.
- A tokio runtime: the client is async and spawns background tasks with `tokio::spawn`.

## Adding the crate

Add the crate from crates.io:

```toml
[dependencies]
pg-boss-rs = "0.6"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
serde_json = "1"
```

The package is `pg-boss-rs`; the library is imported as `pg_boss`.

## Cargo features

| Feature | What it adds |
|---|---|
| `opentelemetry` | Spans for send, fetch, process and settle, and the messaging metrics, through OpenTelemetry. |
| `metrics` | The same metrics through the [`metrics`](https://docs.rs/metrics) facade, without OpenTelemetry. |
| `chrono` | Conversions between `Timestamp` and `chrono::DateTime<Utc>`, for code that already uses chrono. |
| `codec-aes-gcm` | The `AesGcm` [payload codec](../guide/codecs.md): payloads stored encrypted with AES-256-GCM. |
| `codec-zstd` | The `Zstd` [payload codec](../guide/codecs.md): payloads stored compressed with zstd. |

## A database to try it

The repository ships a `docker-compose.yaml` with PostgreSQL 18 on `127.0.0.1:54329`
(user `postgres`, password `postgres`, database `pgboss`):

```bash
docker compose up -d
```

The client creates its schema (`pgboss` by default) on the first `start()`. The database user
needs the right to create a schema, or the schema must already exist; see
[Migrations and the CLI](../operations/migrations.md).

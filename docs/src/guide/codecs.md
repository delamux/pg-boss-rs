# Payload codecs

A typed queue can store its payloads compressed, encrypted or both. Set a codec on the queue and
its `send`, `flow_job`, `fetch`, `lease` and `work` encode and decode on their own; the handler
still receives `&T`.

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# #[derive(serde::Serialize, serde::Deserialize)]
# struct Invoice { customer: String, cents: u64 }
# fn load_key_from_your_secret_store() -> [u8; 32] { [7; 32] }
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
# let invoice = Invoice { customer: "acme".into(), cents: 4_200 };
use pg_boss::{AesGcm, PayloadCodec, Zstd};

let key: [u8; 32] = load_key_from_your_secret_store();
let invoices = boss
    .queue::<Invoice>("invoices")?
    .with_codec(Zstd::default().then(AesGcm::new("2026-12", &key)?));

invoices.send(&invoice).await?;
# Ok(())
# }
```

The `data` column stays `jsonb`, so nothing in the schema changes. What it holds is an envelope
naming the codec:

```json
{"$codec": "zstd+aes-256-gcm", "payload": "AQcyMDI2LTEy..."}
```

## When to use one

- **Encryption** (`AesGcm`, feature `codec-aes-gcm`): payloads with personal data, tokens or
  anything that whoever reads the database, its backups or its logs should not see. AES-GCM also
  authenticates: a payload altered in the database fails to decrypt instead of reaching a handler.
- **Compression** (`Zstd`, feature `codec-zstd`): payloads of a few kilobytes and up, to keep the
  job table, its backups and its replicas small. Small payloads gain nothing.
- **Neither**: payloads that only carry ids, such as `{"order_id": 42}`. This is the common case.

Chain codecs with `then`, compression first: encrypted bytes do not compress.

## What changes for the queue

- Every sender and worker of the queue needs the same codec. A worker with another codec, or
  without one, sees the envelope; Node workers see it too.
- A job whose payload the codec cannot decode (plain JSON, another codec, an altered payload or an
  unknown key) never reaches the handler: it fails with a `PayloadError` output and follows the
  queue's retry and dead letter rules, as a payload that does not deserialize does. Drain the
  queue before turning a codec on.
- PostgreSQL no longer sees inside the payload, so `find_jobs` cannot filter by its content. Keep
  what you search by in `singleton_key` or `group_id`.

## Rotating keys

Each payload stores the id of the key that encrypted it. To rotate, make the new key current and
keep the old one until its jobs are gone:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
# let new_key = [1_u8; 32];
# let old_key = [2_u8; 32];
let codec = AesGcm::new("2027-01", &new_key)?
    .with_previous_key("2026-12", &old_key)?;
# Ok(())
# }
```

A payload under a key the codec does not hold fails with `CodecError::UnknownKey`, which names
the key.

## Your own codec

Implement `PayloadCodec` to use a KMS, another cipher or another compressor:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
use pg_boss::{CodecError, PayloadCodec};

struct Kms { /* client */ }

impl PayloadCodec for Kms {
    fn name(&self) -> &str { "kms" }
    fn encode(&self, bytes: &[u8]) -> Result<Vec<u8>, CodecError> {
        // ask the KMS to encrypt the bytes
        # Ok(bytes.to_vec())
    }
    fn decode(&self, bytes: &[u8]) -> Result<Vec<u8>, CodecError> {
        // ask the KMS to decrypt the bytes
        # Ok(bytes.to_vec())
    }
}
```

The name is stored with every payload and checked when decoding, so change it when the stored
format changes.

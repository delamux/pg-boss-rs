# Typed payloads

The core API speaks `serde_json::Value`, like pg-boss. On top of it, the typed API serializes
and deserializes your own types.

## Typed queues

`boss.queue::<T>(name)` binds a queue name to its payload type once. The handle's `send` takes
only a `&T`, so sending the wrong type to a queue is a compile error rather than a failed job,
and `fetch` and `work` hand back `TypedJob<T>`. With the `Invoice` and `Charged` types of the
example under [Per call](#per-call):

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# #[derive(serde::Serialize, serde::Deserialize)]
# struct Invoice { customer: String, cents: u64 }
# #[derive(serde::Serialize, serde::Deserialize)]
# struct Charged { receipt: String }
# async fn charge(_: &str, _: u64) -> Result<String, std::io::Error> { Ok(String::new()) }
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
let invoices = boss.queue::<Invoice>("invoices")?;

invoices.send(&Invoice { customer: "acme".into(), cents: 4_200 })
    .await?;

invoices.work(WorkOptions::default(), |jobs| async move {
    let invoice = jobs[0].data();              // &Invoice, inferred from the handle
    let receipt = charge(&invoice.customer, invoice.cents).await?;
    Ok::<_, HandlerError>(Charged { receipt })
})
.await?;

for job in invoices.fetch(FetchOptions::default()).await? {
    // job.data() is &Invoice
}
# Ok(())
# }
```

`boss.queue` checks the name only; create the queue with `create_queue` as usual. The handle is
cheap to clone and can be stored in your application state. A fetched job whose payload does not
deserialize is failed with a `PayloadError` output and left out of the result, as in a typed
worker.

`invoices.lease(options)` is the typed counterpart of [job leases](fetching.md#job-leases): each
`TypedLease<Invoice>` gives `data()` and `job()`, is settled with `complete` or `fail`, and fails
its job at once if it is dropped unsettled.

## Per call

`send_typed` serializes one value without binding the queue to a type, for a queue that takes
several payload shapes or a sender that does not own the queue's type:

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use pg_boss::{HandlerError, TypedJob, WorkOptions};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Invoice { customer: String, cents: u64 }

#[derive(Serialize)]
struct Charged { receipt: String }

boss.send_typed("invoices", &Invoice { customer: "acme".into(), cents: 4_200 }).await?;
# Ok(())
# }
```

`send_typed` sends plain JSON: it does not know a typed queue's [codec](codecs.md), so a worker
that expects compressed or encrypted payloads fails what it sends with a `PayloadError`. Send to
such a queue through its `TypedQueue`.

Typed workers always go through a typed queue:

- `TypedJob<T>` derefs to `Job`, so `id()`, `signal()` and the rest work; `data()` returns `&T`
  and `into_parts()` gives `(Job, T)`.
- A job whose payload does not deserialize never reaches the handler: it fails with a
  `PayloadError` output and follows the queue's retry and dead letter rules.
- The handler's value is serialized as the output of a single-job batch.

Outside a typed worker, `job.data_as::<T>()` deserializes any job's payload.

A typed queue can also store its payloads compressed or encrypted: see
[Payload codecs](codecs.md).

# Typed payloads

The core API speaks `serde_json::Value`, like pg-boss. On top of it, the typed API serializes
and deserializes your own types.

```rust
use pg_boss::{HandlerError, SendOptions, TypedJob, WorkOptions};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Invoice { customer: String, cents: u64 }

#[derive(Serialize)]
struct Charged { receipt: String }

boss.send_typed("invoices", &Invoice { customer: "acme".into(), cents: 4_200 },
    SendOptions::default()).await?;

boss.work_typed("invoices", WorkOptions::default(),
    |jobs: Vec<TypedJob<Invoice>>| async move {
        let invoice = jobs[0].data();          // &Invoice
        let receipt = charge(&invoice.customer, invoice.cents).await?;
        Ok::<_, HandlerError>(Charged { receipt })
    })
    .await?;
```

- `TypedJob<T>` derefs to `Job`, so `id()`, `signal()` and the rest work; `data()` returns `&T`
  and `into_parts()` gives `(Job, T)`.
- A job whose payload does not deserialize never reaches the handler: it fails with a
  `PayloadError` output and follows the queue's retry and dead letter rules.
- The handler's value is serialized as the output of a single-job batch.

Outside a typed worker, `job.data_as::<T>()` deserializes any job's payload.

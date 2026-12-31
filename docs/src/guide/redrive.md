# Dead letters and redrive

## Dead letter queues

A queue (or a single job) with `dead_letter("name")` copies jobs that fail for good to that
queue. The dead letter queue is an ordinary queue: inspect it, work it, or redrive it.

## Redrive

`redrive` moves failed jobs back into circulation.

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use std::time::Duration;
use pg_boss::{RedriveOptions, Timestamp};

let options = RedriveOptions::builder()
    .source("emails_dlq")        // read from here...
    .destination("emails")       // ...and send back there
    .created_before(Timestamp::now().saturating_sub(Duration::from_secs(3600)))
    .data(json!({ "tenant": 7 })) // only jobs whose payload contains this
    .limit(500)
    .build()?;

let preview = boss.preview_redrive("emails", options.clone()).await?; // dry run
let moved = boss.redrive("emails", options).await?;
# Ok(())
# }
```

`ids(vec![..])` redrives exact jobs.

## Key strict FIFO queues

In a `KeyStrictFifo` queue, a job that fails for good holds back every later job with the same
singleton key. `blocked_keys(name, page)` lists the keys that are stuck (a [`Page`](flows.md#pages) whose cursor is a key); retry,
redrive or delete the failed job to unblock them.

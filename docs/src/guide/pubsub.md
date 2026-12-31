# Pub/sub

Publish an event once and have a job sent to every queue subscribed to it.

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
boss.create_queue("email-welcome", QueueOptions::default()).await?;
boss.create_queue("crm-sync", QueueOptions::default()).await?;

boss.subscribe("user.created", "email-welcome").await?;
boss.subscribe("user.created", "crm-sync").await?;

boss.publish("user.created", json!({ "user": 42 })).await?;
// one job in email-welcome, one in crm-sync
# Ok(())
# }
```

- Each subscribed queue gets its own job, with its own retries and workers.
- Queues deleted since they subscribed are skipped. Any other failure is reported once every
  queue was tried.
- `unsubscribe(event, name)` removes a subscription; `subscriptions(page)` lists them all and
  `event_subscriptions(event, page)` those of one event (see [pages](flows.md#pages)).

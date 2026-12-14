# Pub/sub

Publish an event once and have a job sent to every queue subscribed to it.

```rust
boss.create_queue("email-welcome", QueueOptions::default()).await?;
boss.create_queue("crm-sync", QueueOptions::default()).await?;

boss.subscribe("user.created", "email-welcome").await?;
boss.subscribe("user.created", "crm-sync").await?;

boss.publish("user.created", json!({ "user": 42 }), SendOptions::default()).await?;
// one job in email-welcome, one in crm-sync
```

- Each subscribed queue gets its own job, with its own retries and workers.
- Queues deleted since they subscribed are skipped. Any other failure is reported once every
  queue was tried.
- `unsubscribe(event, name)` removes a subscription; `get_subscriptions(event, after, limit)`
  lists them.

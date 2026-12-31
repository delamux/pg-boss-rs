# Transactional workers

`work_transactional` gives the handler a database transaction. The handler's writes and the
completion of its jobs commit together, or roll back together.

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
boss.work_transactional("payments", WorkOptions::default(), |jobs, mut tx| async move {
    let order = jobs[0].data()["order"].as_i64().unwrap_or_default();
    sqlx::query("INSERT INTO payments VALUES ($1) ON CONFLICT DO NOTHING")
        .bind(order)
        .execute(&mut *tx)
        .await?;
    // Handing the transaction back commits the insert and the completion as one.
    Ok((tx, json!({ "paid": order })))
})
.await?;
# Ok(())
# }
```

- Returning `Err`, or dropping the transaction, rolls back the handler's writes and fails the
  jobs as usual.
- The completion is [fenced](commands.md): if the job's claim was lost while the handler ran
  (it expired and another worker took it), the transaction rolls back instead of committing a
  duplicate.
- The handler may settle jobs of its batch itself through the transaction, with `complete`,
  `fail`, `cancel` or `delete_job` on `boss.on(&mut tx)`. Those jobs keep the state and output
  the handler gave them, the rest of the batch completes, and the transaction commits. Given
  plain ids, these settles are fenced to the attempts the batch was fetched at. Settling a job
  with SQL of the handler's own, or from another connection, counts as a lost claim and rolls
  the batch back.

  ```rust,no_run
  # use std::time::Duration;
  # use pg_boss::*;
  # use serde_json::{json, Value};
  # async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
  boss.work_transactional("payments", WorkOptions::default(), {
      let boss = boss.clone();
      move |jobs, mut tx| {
          let boss = boss.clone();
          async move {
              boss.on(&mut tx).complete("payments", &jobs[0], json!({ "paid": true })).await?;
              Ok((tx, Value::Null))
          }
      }
  })
  .await?;
  # Ok(())
  # }
  ```
- The transaction is bounded in time so that a stuck handler cannot hold locks forever: by
  `transaction_timeout` from the work options, or else by the jobs' `expire_in` plus a margin.
  It is applied with PostgreSQL's `transaction_timeout` (17+) or, on older servers,
  `idle_in_transaction_session_timeout`. Jobs that expire after more than 24 hours require an
  explicit `transaction_timeout`.
- Each loop holds a pool connection while its handler runs. With many loops, size the pool
  accordingly; the client warns (`transactional_pool_headroom`) when it looks too small.

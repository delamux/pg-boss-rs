# How it works

## Everything is a row

pg-boss-rs keeps its state in one PostgreSQL schema (`pgboss` by default):

| Table | Holds |
|---|---|
| `job` | Every job. A partitioned table: queues share the `job_common` partition, or get their own with `partition(true)`. |
| `queue` | Each queue's policy, defaults and cached counts. |
| `schedule` | Cron and RRULE schedules. |
| `subscription` | Event → queue subscriptions for pub/sub. |
| `job_dependency` | Edges between the jobs of a flow. |
| `queue_stats`, `warning` | Optional history of queue counts and warnings. |
| `instance` | The registry of running clients. |
| `bam` | Deferred migration commands (concurrent index builds). |
| `version` | The schema version and maintenance bookkeeping. |

The schema is the one pg-boss 12.42 creates, so both libraries can share it.

## A job's life

```text
            send / insert / schedule / publish / flow
                              │
                              ▼
   ┌────────── created ◀──────────── retry ◀──────┐
   │              │                               │
 cancel         fetch (SKIP LOCKED)          fail / expire,
   │              ▼                         retries left
   │           active ───────────────────────────┘
   │           │    │
   │   complete│    │ fail / expire, no retries left
   ▼           ▼    ▼
cancelled  completed  failed ──▶ dead letter queue (if set)
```

- **created**: waiting for its `start_after` time and a worker.
- **active**: claimed by a worker. If nobody settles it within `expire_in` (15 minutes by
  default), or it misses its heartbeat, maintenance fails it.
- **retry**: failed with retries left (2 by default); it waits `retry_delay`, fixed or with
  exponential backoff.
- **completed**, **failed**, **cancelled**: finished. They are kept for `delete_after`
  (7 days by default) and then removed. Waiting jobs older than `retention` (14 days) expire.

## Fetching

A worker runs one statement that picks the next jobs in priority and creation order, skips the
rows other workers hold (`FOR UPDATE SKIP LOCKED`) and marks them active, all at once. Queue
policies, group limits and singleton keys are enforced in the database, so they hold across
every client, in Rust or Node.js.

## Delivery: at least once

`SKIP LOCKED` hands each job to one worker at a time, so two workers never run the same job
together. A job can still run more than once, one run after another:

- The worker dies, or its handler runs past `expire_in`, before settling the job. Maintenance
  expires it and it is fetched again.
- The handler reached an external service, but the answer was lost on the way back (a timeout, a
  dropped connection). The job fails, is retried, and calls the service again.

No queue built on a database can tell those cases apart from a job that never ran, so pg-boss-rs,
like pg-boss, delivers **at least once**. Make handlers safe to run twice:

- Pass the job id to services that take an idempotency key (`Idempotency-Key` headers in payment
  and mail APIs): the second call returns the first answer instead of acting again.
- Write to your own database in the same transaction that completes the job, with a
  [transactional worker](../guide/transactional.md): the write and the completion commit together
  or not at all.
- Otherwise, record what was done under the job id and check it first, for example in a
  [middleware](../guide/middleware.md).

## Waking workers

Workers poll every `polling_interval` (2 s by default). For queues created with `notify(true)`,
a send also runs `pg_notify`, and the client's LISTEN connection wakes the matching workers at
once; they then poll only every `notify_polling_interval` (30 s) as a safety net. When LISTEN is
unavailable (for example behind a transaction-mode pooler), workers keep polling and a
`listen_notify_unavailable` warning is raised.

## Background tasks

`start()` spawns tasks on the tokio runtime, each one optional:

| Task | Does | Builder switch |
|---|---|---|
| Supervisor | expires, retries and removes jobs, counts queues, raises warnings | `supervise` |
| Timekeeper | sends scheduled jobs; one client holds the cron claim at a time | `schedule` |
| Flow resolver | releases jobs whose dependencies completed | `flow_interval` |
| BAM | runs deferred concurrent index builds after a migration | `bam` |
| Notifier | LISTEN connection that wakes workers | `listen_notify` |
| Registrar | heartbeats into the instance registry | `register_instance` |

Work that must happen once per database (maintenance, cron, BAM) is guarded by advisory locks
or claim rows, so you can run as many clients as you like.

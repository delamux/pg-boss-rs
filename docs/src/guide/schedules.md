# Schedules

A schedule sends a job to a queue at every occurrence of a cron expression or an iCalendar
recurrence rule.

```rust
use pg_boss::{MissedPolicy, ScheduleOptions, SchedulePrecision};

// Every weekday at 09:00, Madrid time.
let options = ScheduleOptions::builder()
    .timezone("Europe/Madrid".parse()?)
    .key("weekday-report")          // several schedules per queue, one per key
    .missed(MissedPolicy::Once)     // after downtime, send one job for the missed runs
    .build()?;
boss.schedule("reports", "0 9 * * 1-5", json!({ "kind": "daily" }), options).await?;

// RRULE, with optional DTSTART, RDATE and EXDATE lines.
boss.schedule("billing", "FREQ=MONTHLY;BYMONTHDAY=1;BYHOUR=6", None,
    ScheduleOptions::default()).await?;
```

Scheduling the same queue and key again replaces the schedule.

## Options

| Option | Default | Meaning |
|---|---|---|
| `timezone` | `TimeZone::UTC` | Zone the expression is read in, a `TimeZone` parsed from an IANA name. |
| `key` | `""` | Distinguishes several schedules on one queue. |
| `missed` | `Skip` | `Skip` sends nothing for occurrences missed while no client ran; `Once` sends one. |
| `precision` | `Minute` | `Minute`: at most one job a minute. `Second`: cron with seconds, a job per occurrence. |
| `send_options` | none | Send options for the jobs it creates (`singleton_next_slot` is minute precision only). |

## How it runs

One client at a time holds the cron claim and sends the due jobs; others stand by and take over
if it stops. Each send moves the schedule's cursor in the same statement, so an occurrence is
sent once even with many clients. Minute-precision schedules also write a bridge row compatible
with Node pg-boss releases older than 12.40.

## Managing schedules

| Method | Does |
|---|---|
| `get_schedules(name, after, limit)` | Lists schedules, optionally for one queue. |
| `get_schedule(name, key)` | Reads one. |
| `unschedule(name, key)` | Removes one. |
| `preview_schedule(cron, timezone, from, count)` | The next occurrences, without the database. |

A stored schedule that no longer parses raises an `invalid_schedule` warning.

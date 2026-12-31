# Schedules

A schedule sends a job to a queue at every occurrence of a cron expression or an iCalendar
recurrence rule.

```rust,no_run
# use std::time::Duration;
# use pg_boss::*;
# use serde_json::{json, Value};
# async fn example(boss: PgBoss) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use pg_boss::{MissedPolicy, ScheduleOptions, SchedulePrecision};

// Every weekday at 09:00, Madrid time.
let options = ScheduleOptions::builder()
    .data(json!({ "kind": "daily" }))   // the payload of every job it sends
    .timezone("Europe/Madrid".parse()?)
    .key("weekday-report")          // several schedules per queue, one per key
    .missed(MissedPolicy::Once)     // after downtime, send one job for the missed runs
    .build()?;
boss.schedule_with("reports", "0 9 * * 1-5", options).await?;

// RRULE, with optional DTSTART, RDATE and EXDATE lines.
boss.schedule("billing", "FREQ=MONTHLY;BYMONTHDAY=1;BYHOUR=6", None).await?;
# Ok(())
# }
```

Scheduling the same queue and key again replaces the schedule.

## Daylight saving time

A recurrence rule behaves like pg-boss across DST transitions:

- A rule stepping by the day or more keeps its wall time. A time a spring-forward gap skips
  (02:30 on the night clocks go from 02:00 to 03:00) does not run that day and does not count
  toward `COUNT`, as RFC 5545 requires. A time a fall-back overlap repeats runs once, at its first
  pass.
- A rule stepping by the hour or less steps in real time, so `FREQ=HOURLY;INTERVAL=2` runs every
  two real hours on both sides of a transition. `BYHOUR`, `BYDAY` and the other parts are read in
  local time.
- An hourly rule that does not pin its hours with `BYHOUR` runs in both passes of a fall-back
  overlap, like `MINUTELY;INTERVAL=60` and cron's `0 * * * *`. Node pg-boss skips the second pass
  of `FREQ=HOURLY`, so a fleet mixing Node and Rust clients can differ on that one hour.
- A rule with `COUNT` needs a `DTSTART` of its own, since COUNT counts from it.

## Days a month lacks

By default a rule skips a day its month does not have: `FREQ=MONTHLY;BYMONTHDAY=31` runs seven
times a year. RFC 7529's `SKIP` moves it instead, in the Gregorian calendar:

```text
RSCALE=GREGORIAN;FREQ=MONTHLY;BYMONTHDAY=31;SKIP=BACKWARD   # the last day of every month
RSCALE=GREGORIAN;FREQ=MONTHLY;BYMONTHDAY=31;SKIP=FORWARD    # the 31st, or the 1st after it
```

It applies to `BYMONTHDAY` and to the day a `DTSTART` on the 29th to the 31st gives, and a moved
day counts toward `COUNT`. Other calendars, and `SKIP` together with `BYDAY`, `BYSETPOS`,
`BYYEARDAY` or `BYWEEKNO`, are refused.

## Options

| Option | Default | Meaning |
|---|---|---|
| `timezone` | `TimeZone::UTC` | Zone the expression is read in, a `TimeZone` parsed from an IANA name. |
| `key` | `""` | Distinguishes several schedules on one queue. |
| `missed` | `Skip` | `Skip` sends nothing for occurrences missed while no client ran; `Once` sends one. |
| `precision` | `Minute` | `Minute`: at most one job a minute. `Second`: cron with seconds, a job per occurrence. |
| `send_options` | none | Send options for the jobs it creates (`debounce` is minute precision only). |

## How it runs

One client at a time holds the cron claim and sends the due jobs; others stand by and take over
if it stops. Each send moves the schedule's cursor in the same statement, so an occurrence is
sent once even with many clients. Minute-precision schedules also write a bridge row compatible
with Node pg-boss releases older than 12.40.

## Managing schedules

| Method | Does |
|---|---|
| `schedules(page)`, `queue_schedules(name, page)` | Lists schedules, all or one queue's (see [pages](flows.md#pages)). |
| `find_schedule(name, key)` | Reads one. |
| `unschedule(name, key)` | Removes one. |
| `preview_schedule(cron)`, `preview_schedule_with(cron, PreviewOptions)` | The next occurrences, without the database: five from now in UTC, or the time zone, start and count you set. |

A stored schedule that no longer parses raises an `invalid_schedule` warning.

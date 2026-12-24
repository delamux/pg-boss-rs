//! The schedule engine: the next five occurrences of common expressions, the work the cron pass and
//! `preview_schedule` do for every schedule. No database is touched.
//!
//! ```bash
//! cargo bench --bench schedule
//! ```
//!
//! `benches/node/schedule.mjs` runs the same expressions through pg-boss on Node.js.

use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use pg_boss::{PgBoss, PreviewOptions, TimeZone, Timestamp};
use tokio::runtime::Runtime;

const EXPRESSIONS: [(&str, &str); 9] = [
    ("cron_weekdays_9", "0 9 * * 1-5"),
    (
        "daily_9",
        "FREQ=DAILY;BYHOUR=9;BYMINUTE=0;BYSECOND=0",
    ),
    (
        "weekdays_9",
        "FREQ=WEEKLY;BYDAY=MO,TU,WE,TH,FR;BYHOUR=9;BYMINUTE=0",
    ),
    ("hourly", "FREQ=HOURLY"),
    (
        "every_2_hours",
        "FREQ=HOURLY;INTERVAL=2",
    ),
    (
        "every_15_minutes",
        "FREQ=MINUTELY;INTERVAL=15",
    ),
    (
        "every_45_minutes_9_to_10",
        "FREQ=MINUTELY;INTERVAL=45;BYHOUR=9,10",
    ),
    (
        "monthly_31",
        "FREQ=MONTHLY;BYMONTHDAY=31",
    ),
    (
        "dtstart_2020_daily",
        "DTSTART:20200101T083000Z\nRRULE:FREQ=DAILY",
    ),
];

fn bench(c: &mut Criterion) {
    let runtime = Runtime::new().expect("tokio runtime");
    let _entered = runtime.enter();
    // A lazy pool that never connects: previews need no database.
    let boss = PgBoss::builder()
        .connection_string("postgres://preview@127.0.0.1:1/none")
        .build()
        .expect("preview client");
    let zone: TimeZone = "Europe/Madrid".parse().expect("zone");
    let from: Timestamp = "2026-10-24T12:00:00Z".parse().expect("instant");
    let mut group = c.benchmark_group("schedule");
    for (name, expression) in EXPRESSIONS {
        group.bench_function(name, |b| {
            b.iter(|| {
                boss.preview_schedule_with(
                    black_box(expression),
                    PreviewOptions::default().timezone(zone).from(from).count(5),
                )
                .expect("preview")
            })
        });
    }
    group.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);

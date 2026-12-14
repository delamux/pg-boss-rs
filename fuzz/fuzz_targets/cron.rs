//! Cron expressions: parsing, and walking the occurrences of what parses.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|input: (&str, u8, i64)| {
    let (text, zone, start) = input;
    let _ = pg_boss::CronExpression::try_from(text);
    // A rule-looking text is read as RRULE; keep this target on cron.
    if !text.contains(['=', ':', ';']) {
        pg_boss::fuzzing::schedule(text, zone, start);
    }
});

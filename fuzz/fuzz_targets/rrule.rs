//! Recurrence rules (RFC 5545): parsing, and walking the occurrences of what parses.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|input: (&str, u8, i64)| {
    let (text, zone, start) = input;
    // Prefix a FREQ part when missing so most inputs are read as a rule rather than cron.
    let rule = match text.contains("FREQ=") {
        true => text.to_string(),
        false => format!("FREQ={text}"),
    };
    pg_boss::fuzzing::schedule(&rule, zone, start);
});
